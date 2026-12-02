# asrlab POC 部署清单

Gateway API + GIE `InferencePool` + Istio 网关 + 自研 EPP 的一整套 K8s 对象。
架构说明见 `docs/architecture.md`，契约见 `CONTRACTS.md`。

## 1. 前置条件

| 项 | 值 |
|---|---|
| 集群 | kind 集群 `lab`，context `kind-lab`，3 节点（见 `manifests/kind-lab.yaml`） |
| 端口映射 | control-plane 容器 30080 → 宿主机 8080（由 kind 提供，只需一次） |
| Istio | 1.32 minimal，`istio-system`，已开 `ENABLE_GATEWAY_API_INFERENCE_EXTENSION` + `SUPPORT_GATEWAY_API_INFERENCE_EXTENSION` |
| CRD | Gateway API v1.7.0、GIE v1.0.1（`inferencepools.inference.networking.k8s.io/v1`） |
| 镜像 | `asrlab/worker:dev`、`asrlab/epp:dev`，已 `kind load`，`imagePullPolicy: IfNotPresent` |
| 命名空间 | `asrlab`（由 `00-namespace.yaml` 创建） |

Istio 没开 GIE 特性时，`InferencePool` 会被当普通对象忽略，HTTPRoute 的 `resolvedRefs` 变 False。

## 2. 文件清单

| 文件 | 内容 |
|---|---|
| `00-namespace.yaml` | Namespace `asrlab` |
| `10-worker.yaml` | Deployment `asr-worker` ×3（`app: asr-worker`，gRPC :50051 / metrics :8080） |
| `20-epp.yaml` | ServiceAccount / Role / RoleBinding / Deployment `endpoint-picker` / Service `endpoint-picker-svc`（:9002，`appProtocol: http2`） |
| `30-inferencepool.yaml` | InferencePool `asr-pool`（selector `app: asr-worker`，targetPort 50051，`failureMode: FailOpen`） |
| `40-gateway.yaml` | Gateway `asr-gateway`（class `istio`，80/HTTP） |
| `50-httproute.yaml` | HTTPRoute `asr-route`（`/asr.v1.AsrService/` 与 `/` → `InferencePool asr-pool`） |
| `60-destinationrule.yaml` | DestinationRule `endpoint-picker-tls`（到 EPP 的 SIMPLE TLS） |
| `70-gateway-nodeport.yaml` | **patch 片段**，把自动生成的 `asr-gateway-istio` Service 改成 NodePort 30080，不参与 `kubectl apply -k` |
| `90-prometheus.yaml` | 单副本 Prometheus（ConfigMap 抓 `app=asr-worker` 的 8080，Role/RoleBinding 只给 `pods` 的 get/list/watch） |
| `91-scaledobject.yaml` | KEDA `ScaledObject`：按 `sum(asr_queue_depth)` 扩缩 `asr-worker`，min 3 / max 8 |
| `kustomization.yaml` | 除 70 之外的全部资源 |

## 3. 构建镜像并载入 kind

```bash
source env.sh                                    # 仓内缓存，别写 $HOME

docker build -f grpc-worker/Dockerfile -t asrlab/worker:dev .
docker build -f epp/Dockerfile         -t asrlab/epp:dev    .

kind load docker-image --name lab asrlab/worker:dev asrlab/epp:dev
```

重新构建后必须重新 `kind load`，再 `kubectl -n asrlab rollout restart deploy/asr-worker`（`IfNotPresent` 不会主动拉新层）。

## 4. 部署顺序

```bash
# 1) 命名空间
kubectl apply -f manifests/00-namespace.yaml

# 2) 其余全部（nodeport patch 不在里面）
kubectl apply -k manifests/
#    不要用 `kubectl apply -f manifests/`：目录里还有 kind-lab.yaml（kind 集群配置）、
#    kustomization.yaml、70 的 patch 片段，都不是 k8s 对象。kubectl 会先把有效对象 apply 掉，
#    再在这 3 个文件上报错并以 exit 1 结束——看着像失败，其实已经部分应用了。

# 3) 等两个 Deployment 起来
kubectl -n asrlab rollout status deploy/asr-worker    --timeout=120s
kubectl -n asrlab rollout status deploy/endpoint-picker --timeout=120s

# 4) 等 istiod 生成网关的 Deployment/Service（通常 10–30s，没有就重试）
kubectl -n asrlab get deploy,svc

# 5) 改 NodePort（Service 名固定为 asr-gateway-istio）
kubectl -n asrlab patch svc asr-gateway-istio --type=strategic \
  --patch-file manifests/70-gateway-nodeport.yaml
```

顺序原因：`InferencePool` 的 `endpointPickerRef` 要能解析到 Service，`HTTPRoute` 要能解析到 `InferencePool`，
但都是声明式引用，晚几秒也会自动重试，只有第 5 步必须等 Service 存在。

## 5. 验证

### 5.1 对象状态

```bash
kubectl -n asrlab get deploy,po,svc
kubectl -n asrlab get inferencepool asr-pool -o yaml | sed -n '/^status:/,$p'
kubectl -n asrlab get gateway asr-gateway  -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}{"\n"}{end}'
kubectl -n asrlab get httproute asr-route  -o jsonpath='{range .status.parents[*].conditions[*]}{.type}={.status} {.reason}{"\n"}{end}'
```

期望：`Accepted=True`、`ResolvedRefs=True`；InferencePool `status.parents` 里 `Accepted=True`。

```bash
kubectl -n asrlab get svc asr-gateway-istio \
  -o jsonpath='{.spec.type} {.spec.ports[?(@.port==80)].nodePort}{"\n"}'   # NodePort 30080
```

### 5.2 数据面：curl 只验网关，grpcurl 才是判据

worker 只说 gRPC（HTTP/2），普通 HTTP/1.1 请求拿不到 200。`curl` 的判据是
**"能收到 Envoy 的响应头"**，而不是状态码：

```bash
curl -sv http://localhost:8080/ 2>&1 | head -20
```

看到 `server: envoy` 之类响应头即说明 宿主机 8080 → 网关 80 通了。

真正的请求验证（无反射时加 `-import-path proto -proto asr.proto`）：

```bash
grpcurl -plaintext \
  -import-path proto -proto asr.proto \
  -d '{"model":"whisper-large-v3","language":"zh","duration_ms":1500}' \
  localhost:8080 asr.v1.AsrService/Transcribe
```

期望返回 `text` / `model` / `worker` / `elapsed_ms`；连发多次看 `worker` 分布，
EPP 正常时应偏向队列浅的那个 Pod，而不是严格轮询。

流式（一行一个请求体）：

```bash
printf '%s\n' '{"data":"","duration_ms":1000}' '{"data":"","duration_ms":1000}' \
| grpcurl -plaintext -import-path proto -proto asr.proto \
  -d @ localhost:8080 asr.v1.AsrService/StreamTranscribe
```

EPP 侧证据：

```bash
kubectl -n asrlab logs deploy/endpoint-picker -f          # 选点日志
kubectl -n asrlab port-forward deploy/endpoint-picker 9090:9090 &
curl -s localhost:9090/metrics | head
```

从集群内绕开宿主机端口映射：

```bash
kubectl -n asrlab run nettest --rm -it --restart=Never \
  --image=curlimages/curl -- -sv http://asr-gateway-istio.asrlab.svc.cluster.local/
```

### 5.3 降级验证（EPP 挂掉）

```bash
kubectl -n asrlab scale deploy/endpoint-picker --replicas=0
# 再跑一次 grpcurl：仍应 200（failureMode: FailOpen → 普通集群 LB），只是分布变随机
kubectl -n asrlab scale deploy/endpoint-picker --replicas=1
```

## 6. 改 NodePort

`30080` 出现在两处，换端口时两处都要改：

1. `manifests/kind-lab.yaml` 的 `extraPortMappings[0].containerPort`（宿主机侧是 `hostPort: 8080`）
2. `manifests/70-gateway-nodeport.yaml` 的 `nodePort`

第 1 处只有重建集群才生效：`kind delete cluster --name lab` + `kind create cluster --config manifests/kind-lab.yaml`。
只改第 2 处而不同步第 1 处，宿主机 8080 就打不到网关了。

改完重新 patch（Service 已存在，patch 可重复执行）：

```bash
kubectl -n asrlab patch svc asr-gateway-istio --type=strategic \
  --patch-file manifests/70-gateway-nodeport.yaml

# 核对
kubectl -n asrlab get svc asr-gateway-istio \
  -o jsonpath='{.spec.type} {.spec.ports[?(@.port==80)].nodePort}{"\n"}'
```

不想用 patch 的替代方案（不动 Istio 生成的对象）：另建一个 `type: NodePort` 的 Service 指向网关 Pod，
但要自己维护 selector（`istio.io/gateway-name=asr-gateway`），Pod 重建后仍可用，代价是多一个对象。

## 7. 语法自检

```bash
# 逐文件解析 + GVK/CRD 发现（不连 API server 落盘）
kubectl apply --dry-run=client -f manifests/00-namespace.yaml
kubectl apply --dry-run=client -f manifests/10-worker.yaml
kubectl apply --dry-run=client -f manifests/20-epp.yaml
kubectl apply --dry-run=client -f manifests/30-inferencepool.yaml
kubectl apply --dry-run=client -f manifests/40-gateway.yaml
kubectl apply --dry-run=client -f manifests/50-httproute.yaml
kubectl apply --dry-run=client -f manifests/60-destinationrule.yaml   # 需先装 Istio CRD
kubectl kustomize manifests/                                          # 渲染检查
```

注意：kubectl 1.27+ 的 `--dry-run=client` **不校验字段名**（`--validate=strict` 也不再拦未知字段），
它只能证明 YAML 能解析、GVK 能解析到 CRD。字段名/必填项的实际校验用：

```bash
# 命名空间建好后（第 4 节第 1 步），server 端 dry-run 会跑完整 schema + CEL，且不落盘
kubectl apply --dry-run=server -k manifests/

# 或者看真实差异
kubectl diff -k manifests/
```

`70-gateway-nodeport.yaml` 是 patch 片段，直接 `kubectl apply -f` 会报
`apiVersion not set, kind not set` —— 这是故意的保险，防止被当成对象 apply。

## 8. 排错

| 现象 | 原因 | 处理 |
|---|---|---|
| `HTTPRoute` `ResolvedRefs=False` | `InferencePool` 未 Ready，或 backendRef 的 group/kind 写错 | `kubectl -n asrlab get inferencepool asr-pool -o yaml`，看 status |
| 所有请求 503，EPP 日志无输出 | 缺 `60-destinationrule.yaml`，或 Service 少了 `appProtocol: http2` | 补对象后重启 EPP Pod |
| 请求成功但分布变随机 | EPP 未就绪，走了 FailOpen 降级 | 看 EPP readiness / 日志 |
| `curl localhost:8080` 连接被拒 | 网关 Service 不是 NodePort，或 kind 没映射 30080 | `kubectl -n asrlab get svc asr-gateway-istio -o yaml` |
| `grpcurl` 报 `Unavailable: server does not support the reflection API` | 没开反射 | 加 `-import-path proto -proto asr.proto` |
| Pod 还在跑旧镜像 | `IfNotPresent` + 旧 tag | 重新 `kind load` 后 `rollout restart` |

## 9. HPA：按队列深度扩缩 `asr-worker`（T14）

链路：`asr-worker /metrics` → Prometheus → KEDA prometheus scaler → `external.metrics.k8s.io` → HPA `keda-hpa-asr-worker-queue` → `asr-worker`。

| 组件 | 对象 | 文件 |
|---|---|---|
| 抓指标 | Deployment/Service `prometheus`、ConfigMap `prometheus-config` | `90-prometheus.yaml` |
| 扩缩规则 | `ScaledObject asr-worker-queue`（ns `asrlab`） | `91-scaledobject.yaml` |
| 控制面 | KEDA 2.18.0（ns `keda`，operator + metrics-apiserver） | `scripts/install-keda.sh` |
| 演示 | 压测 + 采样脚本 | `scripts/demo-hpa.sh` |

### 9.1 安装

```bash
# 1) KEDA（镜像走 ghcr.1ms.run 镜像源 + kind load；会去掉 admission webhook）
scripts/install-keda.sh

# 2) Prometheus（镜像已 kind load：docker.1ms.run/prom/prometheus:v3.5.0）
kubectl apply -f manifests/90-prometheus.yaml
kubectl -n asrlab rollout status deploy/prometheus

# 3) ScaledObject —— KEDA 会立刻生成 HPA
kubectl apply -f manifests/91-scaledobject.yaml
kubectl -n asrlab get scaledobject,hpa
```

期望：

```
NAME                                    SCALETARGETNAME   MIN  MAX  READY  ACTIVE  TRIGGERS
scaledobject.keda.sh/asr-worker-queue   asr-worker        3    8    True   False   prometheus

NAME                          REFERENCE            TARGETS     MINPODS  MAXPODS  REPLICAS
keda-hpa-asr-worker-queue     Deployment/asr-worker  0/5 (avg)  3        8        3
```

`TARGETS` 是真实数值（0 表示当前队列为空），不是 `<unknown>`；`kubectl describe hpa` 里应看到
`ScalingActive=True / ValidMetricFound`。

### 9.2 关键参数

| 项 | 值 | 说明 |
|---|---|---|
| query | `sum(asr_queue_depth{namespace="asrlab",app="asr-worker",tier!="slow"})` | 只统计"快" worker；`asr-worker-slow` 是 T11 的异构 fixture，它的队列不该驱动快节点扩容 |
| threshold | `5` | KEDA 的意图：`desired = ceil(当前副本数 × 指标均值 / 5)`，即每个副本约 5 个排队请求 |
| activationThreshold | `2` | 队列 < 2 时 ScaledObject 不激活，副本回到 `minReplicaCount` |
| min / max | `3` / `8` | 下限与 `10-worker.yaml` 的 3 副本一致 |
| pollingInterval / cooldownPeriod | `5s` / `60s` | KEDA 轮询与"活跃转非活跃"的冷却 |
| behavior | scaleUp 100%/15s 或 +5 pods/15s；scaleDown 50%/30s，稳定窗口 30s | 避免抖动 |

改阈值只改 `91-scaledobject.yaml` 里的 `threshold`，`kubectl apply -f` 后 KEDA 会同步到 HPA。

### 9.3 跑一轮

```bash
# 网关端口转发（另开一个终端）
kubectl -n asrlab port-forward svc/asr-gateway-istio 18080:80

# 演示：60 rps / 60 并发 / 每请求 20–30s 音频 / 90s
scripts/demo-hpa.sh 90 60 60
```

**为什么要 20–30s 音频**：worker 的处理耗时 = `duration_ms / SPEEDUP`，`SPEEDUP=100` 时
200–400ms 的音频只占 2–4ms，3 副本 × `MAX_CONCURRENCY=4` 要 ~4000 rps 才排得满，压不出来队列。
20–30s 音频对应每请求 200–300ms，3 副本的饱和点降到 ~48 rps，60 rps 就能堆出 40+ 的队列深度。

**为什么演示脚本把 `asr-worker-slow` 缩到 0**：它在同一个 `InferencePool` 里分走约 25% 流量，
而 `SPEEDUP=1` 意味着每个 20–30s 音频要跑 20–30s，会把客户端并发全部占死，队列只会堆在它身上。
脚本退出时（`trap`）会自动把 `asr-worker-slow` 恢复成 1、把 `asr-worker` 回落到 3。

### 9.4 实测记录（2026-11-29，kind lab）

| 时刻 | `kubectl get hpa` TARGETS | `asr-worker` 副本 | 观测 |
|---|---|---|---|
| 基线 | `0/5 (avg)` | 3/3 | 空闲 |
| 加载 t=5s | — | 3/3 | `asr_queue_depth` 合计 46 |
| 加载 t=10s | `13667m/5 (avg)` | 8 期望 / 5 就绪 | 开始扩容 |
| 加载 t=20s | — | 8/8 | 队列被排空到 0 |
| 加载 t=46s | `0/5 (avg)` | 4/4 | 队列消失后开始缩容 |
| 加载结束 t=86s | `0/5 (avg)` | 3/3 | 回到下限 |
| 压测汇总 | — | 峰值 8 | 5245 请求，无错误；p50 284ms / p95 1.38s（排队导致的长尾在扩容后被拉平） |

完整复制：

```bash
scripts/demo-hpa.sh 90 60 60
# 或手动：
kubectl -n asrlab scale deploy asr-worker-slow --replicas=0
/tmp/uclient-darwin -addr localhost:18080 -rps 60 -concurrency 60 -duration 90s -min-ms 20000 -max-ms 30000
kubectl -n asrlab get hpa -w
```

### 9.5 已知限制

- 集群没有 metrics-server，`kubectl top` 仍不可用；`kubectl get hpa` 能出数值是因为 KEDA 的
  `external.metrics.k8s.io`，与 CPU 指标无关。
- KEDA 的 admission webhook 没有安装（`scripts/install-keda.sh` 故意剔除）：写错的 `ScaledObject`
  只会在 CRD schema 层被拒，不会在 admission 层给出更友好的报错。
- 压测期间 kind 控制面会明显变慢（API 请求从 ~50ms 涨到数秒），这是单机 kind 的 CPU 竞争，
  不是 HPA 的问题；采样脚本里对 `kubectl` 都加了超时。
