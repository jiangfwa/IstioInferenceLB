# Worker 架构

## 并发模型
- 单进程同时提供 gRPC（`:50051`）与 HTTP 指标/健康检查（`:8080`），proto 代码只读复用 `proto/gen`。
- 并发闸门是容量 `MAX_CONCURRENCY`（默认 4）的带缓冲 channel；unary 请求与流式会话都先取槽位，处理完释放。
- 槽位满时请求 FIFO 等待，等待数计入 `asr_queue_depth`；等待数超过 `MAX_QUEUE`（默认 64）立即返回 `ResourceExhausted`。
- 流式会话从建立到服务端发完最后一个 chunk 期间独占一个槽位，每个流由 gRPC 自己的 goroutine 驱动。
- 模拟耗时 = `max(duration_ms, 1000) / SPEEDUP`，sleep 响应 ctx 取消；排队中被取消的请求不占队列。

## 指标语义
- `asr_active_requests` / `asr_active_streams`：已拿到槽位、正在处理的 unary 请求数 / 流式会话数。
- `asr_queue_depth`：已等待但尚未拿到槽位的请求数（unary 与流式合计）。
- `asr_gpu_mem_ratio`：`0.15 + 0.8*(active_requests+active_streams)/MAX_CONCURRENCY`，封顶 1.0，纯模拟。
- `asr_model_loaded{model}`：启动时由 `MODELS` / `UNLOADED_MODELS` 固化，1 已加载、0 未加载。
- `asr_request_duration_seconds`：unary 处理耗时与流式会话时长直方图，不含排队时间。
- 所有 gauge 由 atomic 实时状态计算，scrape 无锁且不会漂移。
