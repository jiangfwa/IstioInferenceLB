# grpc-worker（mock ASR worker）

模拟 ASR 推理服务：`asr.v1.AsrService` 跑在 `:50051`，Prometheus 指标与健康检查跑在 `:8080`。
处理耗时按 `duration_ms / SPEEDUP` 模拟，默认加速 100 倍，本地压测无需真等音频时长。
并发上限默认 4，超出排队，队列超过 64 返回 gRPC `ResourceExhausted`。

## 本地运行

```bash
cd /path/to/IstioInferenceLB
source ./env.sh
go build -o /tmp/worker ./grpc-worker
/tmp/worker
```

默认监听 `:50051`（gRPC）与 `:8080`（HTTP）。若本机 8080 被占用（如 Docker Desktop），
可只改 HTTP 端口：`HTTP_PORT=18080 /tmp/worker`。

```bash
curl -s localhost:8080/healthz        # ok
curl -s localhost:8080/metrics | grep '^asr_'
```

## 环境变量

| 变量 | 默认值 | 说明 |
|---|---|---|
| `SPEEDUP` | `100` | 耗时倍率：实际 sleep = `duration_ms / SPEEDUP` |
| `MAX_CONCURRENCY` | `4` | 同时处理的 unary 请求 + 流式会话上限 |
| `MAX_QUEUE` | `64` | 排队上限，超过即 `ResourceExhausted`；`0` 表示不排队 |
| `WORKER_ID` | hostname | 写入 `TranscribeResponse.worker` / `TranscriptChunk.worker` |
| `MODELS` | `whisper-large-v3,whisper-tiny` | 逗号分隔；每项导出 `asr_model_loaded{model}=1` |
| `UNLOADED_MODELS` | 空 | 逗号分隔；覆盖为 `0`（可只列 `UNLOADED_MODELS`，也会导出 0） |
| `GRPC_PORT` | `50051` | gRPC 端口（便于本机并行跑多个 worker） |
| `HTTP_PORT` | `8080` | 指标端口 |

`duration_ms <= 0` 按 1000ms 处理。响应里的 `elapsed_ms` 是实际处理耗时，不含排队等待。

## 指标语义

| 指标 | 类型 | 含义 |
|---|---|---|
| `asr_active_requests` | gauge | 正在处理的 unary 请求数 |
| `asr_active_streams` | gauge | 进行中的流式会话数 |
| `asr_queue_depth` | gauge | 等待并发槽位的请求数 |
| `asr_gpu_mem_ratio` | gauge | `0.15 + 0.8*(active_requests+active_streams)/MAX_CONCURRENCY`，封顶 1.0 |
| `asr_model_loaded{model}` | gauge | 模型是否加载，1/0 |
| `asr_request_duration_seconds` | histogram | unary 处理耗时 / 流式会话时长（秒） |

## 行为说明

- unary 与流式会话共享同一组并发槽位；排队中的请求计入 `asr_queue_depth`。
- `StreamTranscribe` 每个 chunk 回一条 `TranscriptChunk`，最后一条 `final=true`。
  服务端会先读下一个 chunk 再回当前 chunk，因此客户端需要**流水线发送**（发完所有 chunk 后
  `CloseSend`，再收响应）；严格“发一块等一块”的 ping-pong 客户端会死锁。
- 收到 SIGINT/SIGTERM 时优雅退出。

## 镜像

仓库根目录为构建上下文：

```bash
docker build -f grpc-worker/Dockerfile -t asrlab/worker:dev .
```

多阶段构建：`golang:1.26.3` 里编出静态二进制，运行阶段基于本地已有的 `busybox:1.36`。
