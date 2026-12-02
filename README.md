# Istio + Gateway API Inference Extension POC

在一个 3 节点的 kind 集群里跑通 **Gateway API → InferencePool → 自研 EPP → 4 个 gRPC worker**，
把「按 GPU 队列选 Pod」和「Service 随机转发」放在同一条链路上做压测对比。

| 指标 | 普通 Service 轮询 | 走 EPP 选点 |
|---|---|---|
| p95（3 快 1 慢） | 503 ms | **10.6 ms** |
| 落到慢节点的请求 | 9.4% | **3.3%** |
| EPP 全挂 | — | 100% 成功，回落 `LEAST_REQUEST` |

> 数据来自第一轮生效状态（30 rps / 12 并发 / 每请求 500 ms，3 个正常 worker + 1 个 `SPEEDUP=1` 慢节点）。
> 2026-12-02 复测时 Istio 的 ext_proc 退化成占位集群 `dummy`，EPP 不参与选点，两条链路都回到 503 ms —— 见 [已知问题](#7-已知问题)。

![一次请求如何被选到 Pod](docs/images/01-principle.png)

## 1. 原理：为什么网关要自己选 Pod

普通的 `Service` 是 ClusterIP + kube-proxy，**随机**把连接丢给某个 Endpoint。
网关看不到目标 Pod 的队列长度、在途请求数、KV cache 占用，更不知道哪个 Pod 已经加载了哪套 LoRA。

Gateway API Inference Extension 的做法是：给网关加一个「外挂选点器」。

- `InferencePool`：声明「这批 Pod 是一个推理池」（label selector + 端口），**替代 Service 当 backendRef**。
- `EPP`（Endpoint Picker）：独立 Deployment，实现 Envoy 的 `ext_proc` gRPC 协议，在请求 header 阶段决定去哪个 Pod。
- 网关拿到 `podIP:port` 后**直连 Pod**，不经过 kube-proxy，也不经过 Service。

| 关注点 | Service | InferencePool + EPP |
|---|---|---|
| 选谁 | kube-proxy 随机 | EPP 按队列/在途/KV cache/LoRA 打分 |
| 粒度 | 连接级 | 请求级 |
| 看不到的信息 | 队列、GPU、模型 | 全部纳入打分 |
| 降级 | 无 | `failureMode: FailOpen` → 回落 LEAST_REQUEST |

关键认知：**网关不选点，只执行**。EPP 把选点结果写进 header 和动态 metadata，
网关的 `override_host` 负载均衡策略读 metadata 覆盖目标；读不到就回落普通 LB。

## 2. 一次请求发生了什么

![请求时序](docs/images/02-sequence.png)

1. 客户端把 gRPC 请求发给 Gateway（`POST /asr.v1.AsrService/Transcribe`）。
2. 网关在 **request headers 阶段**通过 ext_proc 问 EPP：这个请求发哪？
3. EPP 打分，返回 `x-gateway-destination-endpoint = 10.244.1.2:50051`。
4. 网关把请求直连该 Pod；body 阶段 EPP **原样回显**每一个 chunk（原因见坑 2）。
5. 响应沿原路返回。EPP 全程不看业务 payload，只做选点。

## 3. 实测结果

场景：3 个正常 worker（每请求 5 ms，`SPEEDUP=100`）+ 1 个慢 worker（500 ms，`SPEEDUP=1`），
30 rps / 12 并发 / 15 s / 每请求 500 ms。

| 路径 | p50 | p95 | p99 | 慢节点占比 | 失败 |
|---|---|---|---|---|---|
| 对照：`asr-route-base` → Service 轮询 | 8.2 ms | 502.7 ms | 503.8 ms | 9.35% | 0 |
| **EPP**：`asr-route` → InferencePool | 8.7 ms | **10.6 ms** | 504.9 ms | **3.3%** | 0 |

- p95 降 98%：慢节点被 EPP 的 in-flight 计数挡住，不会在两次指标抓取之间被反复选中。
- p99 没降：1 s 的指标抓取窗口内仍会选中慢节点一两次。想彻底解决要给 EPP 加主动 probe 或更快的指标通道。
- 故障演练：负载中删 worker Pod → 449/449 成功；把 EPP 副本缩到 0 → 79/79 成功（FailOpen → LEAST_REQUEST，p95 升到 327 ms）。
- 流式：12303 个会话失败 2（0.02%），`asr_active_streams` 与并发一致，结束后 active/queue 归零。

## 4. 部署

![集群拓扑](docs/images/03-deploy.png)

前置：Docker Desktop、kind、kubectl、istioctl 1.32、Go 1.26。本机没有 buildx 也能跑（用 `docker commit` 打镜像）。

```bash
# 0) 每个新 shell 都要 source：把 GOPATH/GOMODCACHE/GOCACHE 都锁在仓库内，GOPROXY 走 goproxy.cn
source ./env.sh

# 1) 集群（3 节点，control-plane 把 30080 映射到宿主机 8080）
kind create cluster --config manifests/kind-lab.yaml
kubectl cluster-info --context kind-lab

# 2) CRD：Gateway API v1.7.0 + GIE v1.0.1
kubectl apply -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.7.0/standard-install.yaml
kubectl apply -k "https://github.com/kubernetes-sigs/gateway-api-inference-extension/config/crd?ref=v1.0.1"

# 3) Istio 1.32：两个开关都要开
istioctl install -y --set profile=minimal \
  --set values.pilot.env.SUPPORT_GATEWAY_API_INFERENCE_EXTENSION=true \
  --set values.pilot.env.ENABLE_GATEWAY_API_INFERENCE_EXTENSION=true

# 4) 构建镜像并装进 kind（一条命令做交叉编译 + docker commit + kindload）
bash scripts/build-images.sh all

# 5) 部署（只支持 -k，不要用 -f manifests/）
kubectl apply -k manifests/

# 6) 两个入口：18080 走 EPP，18081 是对照
kubectl -n asrlab port-forward svc/asr-gateway-istio      18080:80 &
kubectl -n asrlab port-forward svc/asr-gateway-base-istio 18081:80 &
```

验证链路是否真的走了 EPP（**唯一可靠探针**）：

```bash
kubectl -n asrlab exec deploy/endpoint-picker -- wget -qO- localhost:9090/metrics | grep epp_picks_total
```

数字必须随请求增长。增长为 0 时请求仍会 200，但选点已经退化（见坑 5）。

集群里的对象：

| 文件 | 对象 | 作用 |
|---|---|---|
| `00-namespace.yaml` | Namespace `asrlab` | 全部工作负载 |
| `10-worker.yaml` | Deployment `asr-worker` ×3 | 模拟模型服务器，50051 gRPC + 8080 `/metrics` |
| `15-worker-slow.yaml` | Deployment `asr-worker-slow` | `SPEEDUP=1` 的坏节点，制造异构 |
| `20-epp.yaml` | Deployment + Service `endpoint-picker-svc` | 自研 EPP，9002 ext_proc / 9090 metrics |
| `30-inferencepool.yaml` | InferencePool `asr-pool` | 选 Pod，`failureMode: FailOpen` |
| `35-inferenceobjectives.yaml` | InferenceObjective ×2 | `asr-realtime=10`、`asr-batch=-10` |
| `40-gateway.yaml` | Gateway `asr-gateway` | istio class，HTTP/80 |
| `50-httproute.yaml` | HTTPRoute `asr-route` | backendRef → InferencePool |
| `55-grpcroute.yaml` | GRPCRoute `asr-grpc-route` | gRPC 原生路由，backendRef 同样指池 |
| `80-baseline.yaml` | Gateway + HTTPRoute + Service | 对照组：直连 Service 轮询 |

## 5. 开发方式

### 5.1 代码地图

| 目录 | 行数 | 内容 |
|---|---|---|
| `grpc-worker/` | 593 | mock ASR：`Transcribe`、`StreamTranscribe`、`/metrics`、`/healthz` |
| `epp/` | 3335 | 自研 EPP：`extproc.go` 协议、`picker.go` 打分、`discovery.go` 端点、`scrape.go` 指标、`priority.go` 优先级 |
| `grpc-unary-client/` | 601 | 定速压测：p50/p95/p99、按 worker 分布、`-objective` |
| `grpc-streaming-client/` | 683 | 流式压测：首包、端到端、会话成功率 |
| `manifests/` | 1064 | 全部 K8s 对象 + kustomization |
| `scripts/` | 258 | 构建镜像、装 kind、装 KEDA、扩缩容演示 |

三条契约写在 [`CONTRACTS.md`](CONTRACTS.md)，动代码前先读：

1. **gRPC 契约**：`proto/asr.proto` 定义 `asr.v1.AsrService`，worker 实现、客户端生成 stub。
2. **指标契约**：worker 必须暴露 `asr_active_requests`、`asr_active_streams`、`asr_queue_depth`、`asr_gpu_mem_ratio`、`asr_model_loaded{model}`。
3. **ext_proc 契约**：EPP 只在 header 阶段决策，返回 header mutation + `envoy.lb` metadata，值必须一致；body 阶段原样回显。

### 5.2 改代码 → 上集群

```bash
source ./env.sh

go test -race ./epp/... ./grpc-worker/...   # 单测（EPP 有 35 个顶层测试）
bash scripts/build-images.sh epp            # 交叉编译 + docker commit + kindload
kubectl -n asrlab rollout restart deploy/endpoint-picker
```

为什么不用 `docker build`：本机 buildx 需要写 `~/.docker/buildx/activity`，被文件沙箱拒绝；
所以二进制在宿主机交叉编译，再用 `busybox:1.36` 做底包 `docker commit`。`scripts/build-images.sh` 封装了这整套。

为什么不用 `kind load docker-image`：Docker Desktop 拉下来的 manifest list 里带本地缺失的 blob，
`ctr images import --all-platforms` 会报 `content digest ... not found`。
`scripts/kindload.sh` 用 `docker save` 管道 + `ctr images import`（不带 `--all-platforms`）绕开。

### 5.3 压测

```bash
GOOS=darwin GOARCH=arm64 go build -o /tmp/uclient-darwin ./grpc-unary-client
GOOS=darwin GOARCH=arm64 go build -o /tmp/sclient-darwin ./grpc-streaming-client

/tmp/uclient-darwin -addr localhost:18080 -rps 30 -concurrency 12 -duration 15s -min-ms 500 -max-ms 500
/tmp/uclient-darwin -addr localhost:18081 -rps 30 -concurrency 12 -duration 15s -min-ms 500 -max-ms 500
/tmp/sclient-darwin -addr localhost:18080 -streams 6 -chunks 8 -chunk-ms 20
```

## 6. 五个必须知道的坑

1. **gateway → EPP 的 DestinationRule 要删掉**。官方 task 给 EPP 配了 SIMPLE TLS，自研 EPP 是明文 gRPC，
   开了就是 `TLS_error: WRONG_VERSION_NUMBER`。`manifests/60-destinationrule.yaml` 已从 kustomization 移出。
2. **ext_proc 的 body 必须原样回显**。Istio 给 InferencePool 路由配的是 `request_body_mode: FULL_DUPLEX_STREAMED`，
   该模式下 Envoy **不自己转发 body**，只注入 `body_mutation.streamed_response` 里的字节。
   回普通 `BodyResponse` → `Spurious response message` → 请求 500；完全不回 → 请求挂住。
3. **gRPC 后端要一条 h2 DestinationRule**。Istio 给 InferencePool 生成的 shadow Service 端口名固定 `http-N`，
   Envoy 按 HTTP/1.1 连 gRPC server → UPE。加：
   ```yaml
   spec:
     host: asr-pool-ip-0e9142c9.asrlab.svc.cluster.local   # 名字带 hash，用 kubectl get svc 查
     trafficPolicy: {connectionPool: {http: {h2UpgradePolicy: UPGRADE}}}
   ```
4. **EPP 不能 panic**。`Pick()` 曾因候选分数为 `NaN` 让并列集为空、`% len(tied)` 除零；
   重启窗口内 Envoy 对每个请求报 `no healthy upstream`，客户端看到 1.3%–3.6% 的 `Unknown`。
   现在非有限分数被 clamp 到 ±1e9，`Process` 也加了 `recover()`。
5. **ext_proc 会静默退化**。Istio 1.32 下 HCM 里 ext_proc 的 `cluster_name` 偶尔变成占位 `dummy`，
   真实集群只留在路由级 override 里。此时请求全 200、网关无告警，但 EPP 收不到连接。
   删 Gateway / 重启 istiod 都不保证恢复，**只能用 `epp_picks_total` 是否增长来判断**。

## 7. 已知问题

| 问题 | 现状 |
|---|---|
| ext_proc `dummy` 集群导致选点静默失效 | 未解决，GitHub 上游 issue 待提。复测数据见 `docs/report.md` §7.1 |
| p99 未改善（1 s 抓取窗口） | 已知，需主动 probe 或更快的指标通道 |
| InferenceObjective 端到端降级未复现 | 单测覆盖，集群里因 4 个 worker 分布不均压不出「全过载」窗口 |
| ambient 模式 | 未验证；Istio 的 agentgateway（实验性）支持 InferencePool |

## 8. 文档与参考

- [`docs/report.md`](docs/report.md)：完整报告（结论、数据、六个关键发现、复现步骤）
- [`docs/architecture.md`](docs/architecture.md)：Gateway API / GIE / Istio 支持的原理解释
- [`docs/plan.md`](docs/plan.md)：任务拆解、验收标准、两轮执行结果
- [`CONTRACTS.md`](CONTRACTS.md)：三条契约的细节
- `docs/diagrams/*.html`：上面三张图的可交互版本（暗色/亮色、悬停高亮）

参考：

- [Gateway API](https://gateway-api.sigs.k8s.io/)
- [Gateway API Inference Extension](https://gateway-api-inference-extension.sigs.k8s.io/)
- [Istio: Gateway API Inference Extension task](https://istio.io/latest/docs/tasks/traffic-management/ingress/gateway-api-inference-extension/)
- [Istio feature stages（InferencePool = Beta）](https://istio.io/latest/docs/releases/feature-stages/)
