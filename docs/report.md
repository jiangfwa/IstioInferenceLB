# Istio + Gateway API Inference Extension POC 报告

> 环境：kind（3 节点）、Istio **1.32.0**、Envoy **1.40.3-dev**、Gateway API **v1.7.0**、
> GIE CRD **v1.0.1**、KEDA 2.18、Prometheus；全部跑在本机 Docker Desktop（arm64）。
> 时间：2026-11-29 ~ 2026-12-02。

## 1. 结论摘要

1. **架构成立**：Gateway 按 `HTTPRoute` 选中 `InferencePool`，经 ext_proc 问 EPP「这个请求发哪个 Pod」，
   网关按 `x-gateway-destination-endpoint` + `envoy.lb` metadata 直连 `podIP:port`，绕过 Service 的随机分发。
2. **收益可测**：同一份负载（30 rps / 12 并发 / 每请求 500ms / 3 快 1 慢），
   轮询基线 p95 **502.7ms**，EPP 在生效状态下 p95 **10.6ms**（慢节点命中率 9.4% → 3.3%）。
3. **代价是复杂性**：自研一个 EPP 约 3000 行 Go；另有 4 个只有实测才能发现的坑（见 §6）。
4. **Istio 1.32 的这个能力仍是 Beta**，默认关闭，需要两个 env 才开；ext_proc 的配置在
   Gateway 反复重建后会出现退化为占位 `dummy` 集群的情况（见 §7.1），是当前最大的运维风险。
5. **按队列扩缩容可行**：Prometheus + KEDA，`asr_queue_depth` 触发 HPA，实测副本 3 → 8 → 3。

## 2. 目标

验证三件事：

- InferencePool + EPP 这条链路在真实网关上是否可用；
- 智能选点相对「Service 轮询」能带来多少延迟收益；
- 故障时（EPP 挂、worker 挂）是否可降级。

## 3. 架构

两张图见 [`architecture.md`](architecture.md)（GIE 通用数据流 / Istio 接法）。请求路径：

```
gRPC client → Gateway(asr-gateway) → HTTPRoute(asr-route) → InferencePool(asr-pool)
            → [ext_proc] EPP 选点 → worker podIP:50051
```

组件：

| 组件 | 说明 |
|---|---|
| `grpc-worker` | mock ASR 服务，`MAX_CONCURRENCY=4`、`MAX_QUEUE=64`，暴露 `/metrics` 契约指标 |
| `epp` | 自研 ext_proc EPP：discovery（K8s API）+ scrape（1s）+ 打分 + 优先级 + 429 |
| `grpc-unary-client` / `grpc-streaming-client` | 压测客户端，输出 p50/p95/p99、按 worker 分布 |
| `manifests/` | 全部 K8s/Istio 清单（kustomize） |
| `scripts/` | `kindload.sh`（绕开 kind load 的 manifest list 问题）、`build-images.sh`、`install-keda.sh`、`demo-hpa.sh` |

## 4. 实现规模

| 目录 | 文件 | 行数 |
|---|---|---|
| `epp` | 13 | 2996 |
| `grpc-worker` | 2 | 487 |
| `grpc-unary-client` | 1 | 494 |
| `grpc-streaming-client` | 1 | 592 |
| `proto` | 3 | 558 |
| `manifests` | 16 | 755 |
| `scripts` | 4 | 258 |

EPP 单测 35 个（`go test -race ./epp/...` 全过），其中 3 个是 panic 回归测试。

## 5. 结果

### 5.1 延迟对比（30 rps / 12 并发 / 15s / 每请求 500ms）

| 路径 | ok | p50 | p95 | p99 | 慢节点占比 |
|---|---|---|---|---|---|
| 基线 Service 轮询（`asr-route-base`） | 449/449 | 7.81ms | **502.72ms** | 503.75ms | 9.35% |
| EPP（生效状态，第一轮） | 449/449 | 8.03ms | **10.6ms** | 504ms | 3.3% |
| EPP（2026-12-02 复测，ext_proc 未生效） | 449/449 | 8.49ms | 503.55ms | 505.11ms | 24.94% |

第三行是 §7.1 的已知问题：ext_proc 没生效时 Envoy 回落到 `LEAST_REQUEST`，
于是慢节点按副本数 1/4 命中（24.94%），比轮询基线还差 —— 这条链路一旦静默失效，**结果会变坏而不是不变**。

### 5.2 流式

- 修复 EPP panic 前：7620 会话，失败 102（1.34%，`Unknown` 98 + `Internal` 4）。
- 修复后：**12303 会话，失败 2（0.02%）**，first-byte p50 2.03ms、e2e p95 104ms。
- 计数无泄漏：流式中 `asr_active_streams=2`（与并发一致），结束后 `active_requests / active_streams / queue_depth` 全 0。

### 5.3 扩缩容（KEDA + Prometheus）

- 空闲 `TARGETS 0/5 (avg)`；压测中 `13667m/5 (avg)`；副本 **3 → 8 → 4 → 3**。
- 5245 请求 0 错误。

### 5.4 故障演练

| 场景 | 结果 |
|---|---|
| EPP 缩到 0 副本 | 79/79 成功（`failureMode: FailOpen` → 回落 `LEAST_REQUEST`） |
| 负载中删除一个 worker Pod | 449/449 成功，0 失败；新 Pod 接 16% 流量 |

### 5.5 路由能力

- `HTTPRoute` + `InferencePool`：可用。
- `GRPCRoute` + `InferencePool`：**可用**（`ResolvedRefs=True`、`Accepted=True`），前提是 listener 的
  `allowedRoutes.kinds` 放行 `GRPCRoute`。
- 模型优先级：`InferenceObjective`（`inference.networking.x-k8s.io/v1alpha2`）+ header
  `x-gateway-inference-objective`；软过载时高优先级越过、低优先级先 429。

## 6. 关键发现（每条都是踩坑换来的）

1. **FULL_DUPLEX_STREAMED 下必须回显 body**。Envoy 1.40 的 ext_proc 在 body 阶段
   要求 `body_mutation.streamed_response`；回普通 `BodyResponse` 会被判 `Spurious response message`
   → 请求 500；完全不回 → 请求挂死。正确做法：把收到的 body 原样塞回 `StreamedBodyResponse`。
2. **DestinationRule 不能照抄官方 task**。官方示例要求 gateway→EPP 走 SIMPLE TLS；
   自研 EPP 是明文 gRPC 时必须删掉，否则 `TLS_error: WRONG_VERSION_NUMBER`。
3. **InferencePool 的 shadow Service 端口名是 `http-0`**，istiod 会把手动 patch 的 `grpc-0` 改回去（12s 内）；
   gRPC 后端要用 `DestinationRule` 的 `h2UpgradePolicy: UPGRADE` 强制 HTTP/2，否则 Envoy 用 HTTP/1.1 连 gRPC server。
4. **EPP 并发选择要自己实现轮询**。分数并列时按字典序会永远选同一个 Pod；改为并列集内 round-robin。
5. **EPP 不能 panic**。`NaN` 分数 → 并列集为空 → `% len(tied)` 除零；进程重启期间 Envoy 对每个请求报
   `no healthy upstream`，客户端看到 1.3%–3.6% 的 `Unknown`。修法：非有限分数 clamp + `recover()`。
6. **istiod 状态会「粘住」**。改 Gateway 的 `allowedRoutes` 后，已有 GRPCRoute 不会重算 Accepted
   （一直 `NotAllowedByListeners`），要重启 istiod 或重建 Gateway。

## 7. 已知问题与未验证

### 7.1 ext_proc 配置退化为 `dummy` 集群（阻塞项）

现象：gateway 的 HCM 里 ext_proc `grpc_service.envoy_grpc.cluster_name` 是占位值 `"dummy"`，
真实 EPP 集群只出现在路由级 `ExtProcPerRoute.overrides.grpc_service` 里。这种状态下：

- 请求全部成功（`failure_mode_allow: true`，静默 fail open）；
- EPP 侧 `epp_picks_total` 不增长、收不到任何连接；
- 网关日志没有任何 `ext_proc` 告警，**从请求结果完全看不出来**；
- 选点退化为 `LEAST_REQUEST`，慢节点命中率从 3.3% 升到 24.94%（比轮询还差）。

观察到它会在 Gateway 反复 apply/重建后出现，偶尔重建后恢复正常。本轮没定位到触发条件，
这是使用 Istio 1.32 的 GIE 时最需要在生产预案里覆盖的场景（监控 `epp_picks_total` 增长率是唯一可靠探针）。

### 7.2 其它

- T13 的端到端降级没稳定复现：4 个 worker 流量分布不均，压不出「所有候选同时过载」的窗口；
  行为由 `TestProcessPriorityHeaderClasses` 在 ext_proc 层覆盖。
- 未验证：多 InferencePool、InferencePoolImport（多集群）、官方 EPP 镜像（`us-central1-docker.pkg.dev` 不可达）。

## 8. 如何复现

```bash
# 0. 集群与 CRD（一次性）
kind create cluster --config manifests/kind-lab.yaml --name lab
kubectl apply -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.7.0/standard-install.yaml
kubectl apply -k "github.com/kubernetes-sigs/gateway-api-inference-extension/config/crd?ref=v1.0.1"
istioctl install -y --set profile=minimal \
  --set values.pilot.env.SUPPORT_GATEWAY_API_INFERENCE_EXTENSION=true \
  --set values.pilot.env.ENABLE_GATEWAY_API_INFERENCE_EXTENSION=true

# 1. 镜像与应用
bash scripts/build-images.sh all
kubectl apply -k manifests/

# 2. 压测（EPP 路径 18080 / 基线 18081）
kubectl -n asrlab port-forward svc/asr-gateway-istio 18080:80 &
kubectl -n asrlab port-forward svc/asr-gateway-base-istio 18081:80 &
go run ./grpc-unary-client -addr localhost:18080 -rps 30 -concurrency 12 -duration 15s -min-ms 500 -max-ms 500
```

细节见 [README](../README.md)，任务拆解见 [plan.md](plan.md)，设计见 [architecture.md](architecture.md)。

## 9. 参考

- <https://gateway-api.sigs.k8s.io/>
- <https://gateway-api-inference-extension.sigs.k8s.io/>
- <https://istio.io/latest/docs/tasks/traffic-management/ingress/gateway-api-inference-extension/>
- <https://istio.io/latest/docs/releases/feature-stages/>
