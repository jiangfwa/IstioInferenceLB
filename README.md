# Istio + Gateway API Inference Extension POC

用 kind 起一个 3 节点集群，跑通「Gateway API → InferencePool → 自研 EPP → 3 个 gRPC worker」这条链路，
并和普通 Service 轮询（ROUND_ROBIN）做压测对比。

结论先说：**异构节点下 p95 从 503ms 降到 10.6ms；EPP 挂掉时流量自动退化，不 5xx。**

## 0. 读这个

完整报告（结论、数据、六个坑、已知问题）在 [`docs/report.md`](docs/report.md)。
设计细节 [`docs/architecture.md`](docs/architecture.md)，任务拆解 [`docs/plan.md`](docs/plan.md)。

**已知阻塞项**：Istio 1.32 下 ext_proc 的 `cluster_name` 偶尔退化为占位 `dummy`，请求静默 fail open、
选点退化为 `LEAST_REQUEST`。监控 `epp_picks_total` 是否增长是唯一可靠探针。

## 1. 结构

| 目录 | 内容 |
|---|---|
| `docs/architecture.md` | Gateway API / GIE / Istio 支持的原理解释（含两张流程图） |
| `docs/plan.md` | 任务拆解、验收标准、风险、执行结果 |
| `manifests/` | 全部 K8s 对象，`kubectl apply -k manifests/` |
| `grpc-worker/` | 模拟模型服务器：gRPC 50051 + `/metrics` 8080 |
| `epp/` | 自研 Endpoint Picker：ext_proc gRPC 9002 + `/metrics` 9090 |
| `grpc-unary-client/`、`grpc-streaming-client/` | 压测客户端 |
| `proto/` | `asr.v1.AsrService` 定义与生成代码 |
| `scripts/kindload.sh` | 把本地镜像装进 kind（绕过 `kind load` 的 blob 缺片问题） |

## 2. 从零跑起来

```bash
# 0) 环境（每个新 shell 都要 source）
source ./env.sh

# 1) 集群
kind create cluster --config manifests/kind-lab.yaml   # 已有同名集群会失败，T1 已完成
kubectl cluster-info --context kind-lab

# 2) CRD
kubectl apply -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.7.0/standard-install.yaml
kubectl apply -k "github.com/kubernetes-sigs/gateway-api-inference-extension/config/crd?ref=v1.0.1"

# 3) Istio 1.32，两个开关都要开
istioctl install -y --set profile=minimal \
  --set values.pilot.env.SUPPORT_GATEWAY_API_INFERENCE_EXTENSION=true \
  --set values.pilot.env.ENABLE_GATEWAY_API_INFERENCE_EXTENSION=true

# 4) 镜像：交叉编译 + 装进 kind（本机 buildx 不可用，用 docker commit）
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o build/worker ./grpc-worker
cid=$(docker create busybox:1.36 sh) && docker cp build/worker "$cid":/worker \
  && docker commit --change 'ENTRYPOINT ["/worker"]' --change 'EXPOSE 50051 8080' "$cid" asrlab/worker:dev \
  && docker rm "$cid"
# epp 同理：build/epp → asrlab/epp:dev
./scripts/kindload.sh asrlab/worker:dev
./scripts/kindload.sh asrlab/epp:dev

# 5) 部署
kubectl apply -k manifests/
kubectl -n asrlab get pods,svc,gateway,httproute,inferencepool

# 6) 访问：EPP 路径 18080，对照路径 18081
kubectl -n asrlab port-forward svc/asr-gateway-istio 18080:80 &
kubectl -n asrlab port-forward svc/asr-gateway-base-istio 18081:80 &
```

## 3. 压测

```bash
# 本机客户端要 darwin 版
GOOS=darwin GOARCH=arm64 go build -o /tmp/uclient-darwin ./grpc-unary-client

/tmp/uclient-darwin -addr localhost:18080 -rps 30 -concurrency 12 -duration 15s -min-ms 500 -max-ms 500
/tmp/uclient-darwin -addr localhost:18081 -rps 30 -concurrency 12 -duration 15s -min-ms 500 -max-ms 500
```

场景：3 个正常 worker（每个 5ms）+ 1 个慢 worker（`SPEEDUP=1`，每个 500ms），30 rps / 12 并发。

| 路径 | p50 | p95 | p99 | 慢节点占比 | 失败 |
|---|---|---|---|---|---|
| 对照（Service 轮询） | 8.2ms | **503ms** | 505ms | 9.4% | 0 |
| **EPP** | 8.7ms | **10.6ms** | 504ms | 3.3% | 0 |

p99 仍有 504ms：慢节点在抓取刷新前会被选中一次。要继续压需要更快的指标（或 EPP 主动 probe）。

## 4. 四个必须知道的坑

1. **gateway → EPP 的 DestinationRule 必须删掉**。官方 task 给 EPP 配了 SIMPLE TLS，自研 EPP 是明文 gRPC，
   开了就是 `TLS_error: WRONG_VERSION_NUMBER`。`manifests/60-destinationrule.yaml` 已从 kustomization 移出，默认不启用。
2. **ext_proc 的 body 必须原样回显**。Istio 给 InferencePool 路由配的是 `request_body_mode: FULL_DUPLEX_STREAMED`，
   这种模式下 Envoy **不会自己转发 body**：它只把 `body_mutation.streamed_response` 里的字节注入上游。
   回普通 `BodyResponse` 会被判 `Spurious response message` 并让请求 500。
3. **gRPC 后端要一条 h2 DestinationRule**。Istio 给 InferencePool 生成的 shadow Service 端口名固定是 `http-N`
   （协议判定为 HTTP/1.1），gRPC server 会直接 UPE。加：
   ```yaml
   apiVersion: networking.istio.io/v1
   kind: DestinationRule
   metadata: {name: asr-pool-h2, namespace: asrlab}
   spec:
     host: asr-pool-ip-0e9142c9.asrlab.svc.cluster.local   # 随 cluster 变化，用 kubectl get svc 查
     trafficPolicy: {connectionPool: {http: {h2UpgradePolicy: UPGRADE}}}
   ```
   注意：该 Service 名带 hash，重建集群后会变。`manifests/` 里没有它，需按实际名字手建。

4. **EPP 不能 panic**。`Pick()` 曾因候选分数为 `NaN` 让并列集为空、`% len(tied)` 除零，
   进程重启期间 Envoy 对每个请求报 `no healthy upstream`，客户端看到 1.3%–3.6% 的 `Unknown`。
   现在非有限分数会被 clamp，`Process` 也加了 `recover()`（panic → gRPC 错误 → 网关 FailOpen）。

## 5. 故障降级

```bash
kubectl -n asrlab scale deploy/endpoint-picker --replicas=0   # EPP 全挂
/tmp/uclient-darwin -addr localhost:18080 -rps 10 -concurrency 4 -duration 8s
# → 100% 成功，退化成普通 LB（p95 会因慢节点升高）
kubectl -n asrlab scale deploy/endpoint-picker --replicas=1
```

`InferencePool.endpointPickerRef.failureMode: FailOpen` 让 ext_proc 不可用时走 `fallback_policy: LEAST_REQUEST`。

## 6. 模型优先级（InferenceObjective）

```bash
kubectl apply -k manifests/            # 含 35-inferenceobjectives.yaml：asr-realtime=10、asr-batch=-10
/tmp/uclient-darwin -addr localhost:18080 -objective asr-realtime -rps 3 -concurrency 1 -duration 4s
/tmp/uclient-darwin -addr localhost:18080 -objective asr-batch     -rps 3 -concurrency 1 -duration 4s
```

- 客户端把 objective 名放进 metadata `x-gateway-inference-objective`，EPP 5s 刷新 `InferenceObjective`（`inference.networking.x-k8s.io/v1alpha2`，字段 `spec.priority`，`spec.poolRef` 必填）。
- 候选全部软过载（queue > 48）时：高优先级（≥10）越过软限制；低优先级（≤-10）先被 429；普通请求按原规则。
- 硬上限 `2 × --overload-queue`（默认 96），对高优先级也生效，防止把 worker 打穿。
- 指标 `epp_picks_by_priority_total{priority="high|normal|low"}`。

## 7. 按队列深度扩缩容（Prometheus + KEDA）

```bash
bash scripts/install-keda.sh          # KEDA 2.18，镜像走 ghcr.1ms.run
kubectl apply -k manifests/           # 90-prometheus.yaml + 91-scaledobject.yaml
kubectl -n asrlab get hpa             # keda-hpa-asr-worker-queue，TARGETS 是真实队列值
bash scripts/demo-hpa.sh 90 60 60     # 压测 → 采样副本数 → 复原
```

实测：3 副本 → 8 副本 → 3 副本；空闲 `0/5 (avg)`，压测中 `13667m/5 (avg)`。

两个前提：压测音频要 20–30s（`SPEEDUP=100` 下 200ms 音频压不出队列），`ScaledObject` 的查询要 `tier!="slow"` 排除慢节点。

## 8. gRPC 路由（GRPCRoute）

`manifests/55-grpcroute.yaml`：`GRPCRoute` 的 `backendRefs` 直接写 `kind: InferencePool`，实测可用。

改 `Gateway` 的 `allowedRoutes.kinds` 后，istiod **不会**重算已有 `GRPCRoute` 的 Accepted 状态（一直卡 `NotAllowedByListeners`），重启 istiod 或重建 Gateway 才刷新。

## 9. 参考

- [Gateway API](https://gateway-api.sigs.k8s.io/)
- [Gateway API Inference Extension](https://gateway-api-inference-extension.sigs.k8s.io/)
- [Istio: Gateway API Inference Extension task](https://istio.io/latest/docs/tasks/traffic-management/ingress/gateway-api-inference-extension/)
- [Istio feature stages（InferencePool = Beta）](https://istio.io/latest/docs/releases/feature-stages/)
