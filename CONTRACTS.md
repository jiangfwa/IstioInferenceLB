# 共享契约（实现方必须遵守）

所有 agent 只改自己目录，不要碰别人的目录、不要改 `go.mod` / `go.sum`、不要运行 `go mod tidy` 或 `go get`。
依赖已预装，直接 `go build ./<你的目录>` 即可。

## 目录归属

| 目录 | 内容 | 归属 |
|---|---|---|
| `proto/` | `asr.proto` + 生成代码 `proto/gen` | 已完成，只读 |
| `grpc-worker/` | mock ASR worker（Go） | worker agent |
| `epp/` | 自研 Endpoint Picker（Go） | epp agent |
| `grpc-unary-client/`, `grpc-streaming-client/` | 压测客户端（Go） | client agent |
| `manifests/` | K8s YAML | manifest agent |
| `docs/` | 文档 | lead |

Go module 名 `asrlab`，proto 包导入路径：`asrpb "asrlab/proto/gen"`。

## 端口

| 组件 | 端口 | 协议 |
|---|---|---|
| worker | 50051 | gRPC（AsrService） |
| worker | 8080 | HTTP（`/metrics`、`/healthz`） |
| epp | 9002 | gRPC（Envoy ext_proc） |
| epp | 9090 | HTTP（`/metrics`） |

## worker 指标契约（Prometheus 文本格式，`/metrics`）

| 指标 | 类型 | 含义 |
|---|---|---|
| `asr_active_requests` | gauge | 正在处理的 unary 请求数 |
| `asr_active_streams` | gauge | 进行中的流式会话数 |
| `asr_queue_depth` | gauge | 因并发上限排队等待的请求数 |
| `asr_gpu_mem_ratio` | gauge | 显存占用比例 0–1（模拟：由并发负载推导） |
| `asr_model_loaded{model="..."}` | gauge | 该模型是否已加载，1/0 |
| `asr_request_duration_seconds` | histogram | 处理耗时 |

worker 行为：`MAX_CONCURRENCY`（默认 4）并发上限，超出进队列；队列超过 `MAX_QUEUE`（默认 64）时返回 gRPC `ResourceExhausted`。
处理耗时 = `duration_ms / SPEEDUP`（默认 SPEEDUP=100，即 1.5s 音频处理 15ms），保证本地压测跑得动。

## EPP 协议契约

1. 网关 → EPP：ext_proc `ProcessingRequest`。若 filter metadata 里有 `x-gateway-destination-endpoint-subset`，只从其中选；否则自行发现 endpoint（InferencePool selector 匹配的 Pod，`podIP:targetPort`）。
2. EPP → 网关：**同时**返回 HTTP header `x-gateway-destination-endpoint`（`ip:port`）与 `dynamic_metadata`，两处值必须完全一致。
3. 无可选 endpoint → 回 503；所有候选都过载（队列超阈值）→ 回 429。
4. 指标抓取：每 1s scrape `http://<podIP>:8080/metrics`，抓不到时按“最差”处理并计数。

默认打分（权重可通过 env 覆盖）：

```
score = 2.0 * (queue_depth / 64)
      + 2.0 * (active_requests + active_streams) / 16
      + 1.0 * gpu_mem_ratio
      + 10.0 * (1 - model_loaded)
```

分数最低者胜出。分数并列（差值 ≤ 1e-9）时，在并列集合内轮询（round-robin，集合按 endpoint 字典序迭代），既均摊又保证序列可复现。

## 构建

```bash
go build ./grpc-worker ./epp ./grpc-unary-client ./grpc-streaming-client
```

镜像构建上下文是仓库根目录，Dockerfile 形如 `docker build -f grpc-worker/Dockerfile -t asrlab/worker:dev .`

打分 active 项取 max(抓取值, EPP 本地 inflight)：抓取 1s 一次，慢节点在两次抓取之间会显得很闲。
