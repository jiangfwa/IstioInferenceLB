# Architecture

> **目标**：为秒级到分钟级的 ASR 请求做负载感知路由，替代轮询 / 随机 LB。
> **选型**：Gateway API 做接入抽象，GIE 的 `InferencePool` 做后端类型，Istio 做数据面，自研 EPP 做打分。

## 1. Overview

四层，每层只干一件事：

| 层 | 组件 | 职责 |
|---|---|---|
| API | Gateway API | 声明"谁监听什么、流量路由到哪" |
| 后端 | GIE `InferencePool` | 声明"后端是一组推理 Pod + 一个选点器" |
| 数据面 | Istio Gateway (Envoy) | 执行转发，每个请求向 EPP 要一个 endpoint |
| 决策 | EPP（自研） | 按 worker 实时负载打分，选 pod |

数据流：`client → Istio Gateway → ext_proc → EPP → podIP:port`

**核心设计**：选点既不在网关里，也不在 Service 里。网关只执行，EPP 只决策。这样换打分算法不用改网关，换网关不用改算法。

---

## 2. Gateway API

Kubernetes SIG-Network 项目，Ingress 的正式继任者。v1.0 GA（2023-10），当前 v1.7。

### 2.1 Gateway API vs Ingress

| | Ingress | Gateway API |
|---|---|---|
| 抽象 | 一个对象干完所有事 | `GatewayClass` / `Gateway` / `Route` 三层 |
| 表达能力 | host + path，其余全靠 annotation | 强类型字段：header / query / method / 权重 / 重试 / 超时 |
| 分权 | 基本没有 | namespace + `ReferenceGrant` 显式授权跨命名空间 |
| 扩展 | 各家 annotation，不可移植 | 标准化的 `backendRef` 与 policy attachment |
| 协议 | HTTP(S) | HTTP、gRPC、TLS、TCP、UDP |
| 状态 | 冻结（只修 bug） | 活跃演进 |

| 角色 | 写什么 | 回答的问题 |
|---|---|---|
| 基础设施提供者 | `GatewayClass` | 这类网关由哪个控制器实现 |
| 集群运维 | `Gateway` | 哪个实例、监听什么端口、允许多大范围的路由挂上来 |
| 应用开发者 | `HTTPRoute` / `GRPCRoute` | 什么请求打到哪个后端 |

Ingress 的问题不是能力弱，而是**所有语义挤在一个对象和一堆注解里**：改 path 要动运维的对象，加 TLS 要动运维的证书名，换个实现注解全废。Gateway API 把"谁负责哪层"变成了 API 结构本身。

### 2.2 Gateway API Implementation

| 实现 | Gateway API | GIE | 备注 |
|---|---|---|---|
| **Istio** | ✅ 官方主推 API | ✅ Beta（1.29+） | 本项目选型 |
| NGINX Gateway Fabric | ✅ HTTP / GRPC / TLS | ✅ 2.x（2.3 起支持多 `InferencePool`） | 经典 NGINX Ingress Controller 仍只支持 Ingress |
| APISIX Ingress Controller | ⚠️ 部分（`Gateway` 的增强字段缺失） | ❌ | 要用需自研 ext_proc 接入 |
| Envoy Gateway / kgateway | ✅ | ✅ | 备选 |

只有实现了 `InferencePool` backendRef + EPP 协议的网关才能接 GIE。前面的实现里，Istio、NGF、Envoy Gateway、kgateway 支持，APISIX 不支持。

---

## 3. Gateway API Inference Extension

Kubernetes 官方子项目（SIG-Network + WG-Serving）。`InferencePool` 已 v1 GA。

**解决的问题**：慢请求 + 稀缺 GPU 下，轮询和最少连接看不到后端真实状态（队列深度、显存、并发槽位、模型是否加载）。GIE 把这层"看状态再分发"的能力抽成标准协议。

| 对象 | 作用 |
|---|---|
| `InferencePool` | `selector` 直接选 Pod、`targetPorts`、`endpointPickerRef` 指向 EPP |
| `InferenceObjective` | 优先级 / 服务目标（可选） |

注意 `InferencePool` 选的是 **Pod 而不是 Service**：Service 走 kube-proxy 随机分发，网关没法指定"就去 10.244.1.7:8000"。

### 3.1 Architecture

```mermaid
flowchart LR
  C["Client<br/>HTTP / gRPC"] --> GW["Gateway<br/>Envoy / NGF / kgateway"]
  GW -->|"① 匹配路由"| R["HTTPRoute"]
  R -->|"backendRef"| P["InferencePool"]
  GW <-->|"② ext_proc"| EPP["EPP<br/>endpoint picker"]
  EPP -.->|"③ 抓指标"| W1["Worker Pod"]
  EPP -.->|"③ 抓指标"| W2["Worker Pod"]
  GW ==>|"④ podIP:port 直连"| W1
  GW ==>|"④ podIP:port 直连"| W2
```

**EPP 协议契约**（三行，实现时只需记这些）：

1. 网关 → EPP：ext_proc gRPC，可选 `x-gateway-destination-endpoint-subset` 给候选列表
2. EPP → 网关：HTTP header `x-gateway-destination-endpoint`（`ip:port`）**加** `dynamic_metadata`，两处值必须一致
3. 返回 **429** = 主动拒流（队列满）；**503** = 无可用 endpoint

**关键事实**：这条协议只传"选哪个 endpoint"，与模型无关。开源 EPP 自带的打分插件（KV cache、prefix cache）是 LLM 专用的——ASR 场景要换掉打分逻辑，协议层照用。

---

## 4. Istio Support GAIE

| 项 | 值 |
|---|---|
| 状态 | Beta，默认关闭 |
| 起始版本 | 1.27 引入，1.29 升 Beta |
| 开关 | `values.pilot.env.ENABLE_GATEWAY_API_INFERENCE_EXTENSION=true` |
| 兼容 | 1.27/1.28 用 `SUPPORT_GATEWAY_API_INFERENCE_EXTENSION`，两个都写最稳 |

Istio 在这里是「Gateway API 的一个 Gateway 实现」：istiod 监听 `InferencePool`，把它编译成 Envoy cluster，并给 `Gateway` 的 listener 挂 ext_proc filter 指向 EPP。**打分逻辑一行都不在 Istio 里。**

### 4.1 Architecture

```mermaid
flowchart LR
  C["gRPC client"] --> GW["Istio Gateway<br/>Envoy + ext_proc"]
  ISTIOD["istiod"] -.->|"xDS（路由 / cluster / ext_proc）"| GW
  ISTIOD -.->|"watch Gateway / HTTPRoute / InferencePool"| API["K8s API"]
  GW <-->|"ext_proc gRPC :9002"| EPP["EPP<br/>自研"]
  GW ==>|"podIP:port"| W1["ASR worker"]
  GW ==>|"podIP:port"| W2["ASR worker"]
  EPP -.->|"scrape /metrics"| W1
  EPP -.->|"scrape /metrics"| W2
  DR["DestinationRule<br/>TLS 到 EPP"] -.-> GW
```

**请求路径五步**：

1. Gateway 按 `HTTPRoute` 命中 `InferencePool` 后端
2. Envoy ext_proc filter 把请求头 / 元数据发给 EPP
3. EPP 用本地指标快照（队列、并发流数、显存、模型加载状态）打分
4. EPP 回选中的 `podIP:port`
5. Envoy 直连该 Pod，绕过 kube-proxy

**需要的对象**：

| 对象 | 关键字段 |
|---|---|
| `Gateway` | `gatewayClassName: istio`，HTTP listener |
| `HTTPRoute` | `backendRefs: {group: inference.networking.k8s.io, kind: InferencePool}` |
| `InferencePool` | `selector`、`targetPorts`、`endpointPickerRef` |
| `DestinationRule` | `host: <epp-svc>`，`tls.mode: SIMPLE`（不加则 ext_proc 连不上） |
| EPP Deployment | `:9002` ext_proc、`:9090` metrics |
| RBAC | `inferencepools` / `pods` 的 get,list,watch |

**边界**：

- 主路径是 ingress Gateway。ambient / waypoint 场景由 agentgateway 支持，Istio 中标注为 experimental
- 按 body 中 `model` 字段路由属于 GIE 的 BBR 能力，各网关支持度不同，Istio 官方示例按 path 匹配
- Istio 网关对 `InferencePool` 的支持同时覆盖 `HTTPRoute` 与 `GRPCRoute`（POC 已实测，见下文第 5 条）

## 实测校验（Istio 1.32.0 / Envoy 1.40.3-dev）

POC 跑通后回头修正了三处与文档不一致的地方，实现时按实测来：

1. **body 阶段必须回显**。Istio 给 `InferencePool` 路由下发的是 `request_body_mode: FULL_DUPLEX_STREAMED`。
   该模式下 Envoy 不转发 body，只把 `body_mutation.streamed_response` 里的字节注入上游；
   普通 `BodyResponse` 会被判 `Spurious response message`，请求直接 500。
2. **官方 task 的 `DestinationRule`（gateway→EPP SIMPLE TLS）不能照抄**。明文 EPP 会 `TLS_error: WRONG_VERSION_NUMBER`。
3. **后端协议由 Istio 生成的 shadow Service 决定**：端口名固定 `http-N` → HTTP/1.1，
   gRPC 后端必然 `UPE`；需要 `DestinationRule` 的 `connectionPool.http.h2UpgradePolicy: UPGRADE` 才切成 h2c。
4. EPP 选点通过 `x-gateway-destination-endpoint` header + `envoy.lb` metadata 传到 Envoy，
   集群用 `override_host` 策略按 metadata 强制选点，metadata 缺失时回落 `LEAST_REQUEST`。

5. **`GRPCRoute` + `InferencePool` 已验证可用**（`ResolvedRefs=True`、`Accepted=True`，流量经 EPP 正常分发）：
   listener 的 `allowedRoutes.kinds` 要放行 `GRPCRoute`；改完这条后 istiod 不重算已有路由的状态，需重启 istiod 或新建 Gateway。
6. `InferenceObjective`（`inference.networking.x-k8s.io/v1alpha2`）已在 POC 中启用：客户端用 header
   `x-gateway-inference-objective` 选 objective，EPP 按 `spec.priority` 决定软过载时谁先被 429。

## 参考

- [Gateway API](https://gateway-api.sigs.k8s.io/)
- [Gateway API Inference Extension](https://gateway-api-inference-extension.sigs.k8s.io/)
- [GIE 实现者指南（EPP 协议）](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/main/site-src/guides/implementers.md)
- [Istio: Gateway API Inference Extension](https://istio.io/latest/docs/tasks/traffic-management/ingress/gateway-api-inference-extension/)
- [Istio feature stages](https://istio.io/latest/docs/releases/feature-stages/)
