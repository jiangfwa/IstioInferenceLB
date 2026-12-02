# unary 压测模型与指标口径

- 节奏：ticker 每 `1/-rps` 秒触发一次，经无缓冲 job channel 交给 worker；所有槽位忙时丢弃该 tick 并计入 `skipped`，实测速率恒 ≤ `-rps`，不排队、不补发。
- 并发：`-concurrency` 个常驻 worker 即严格在途上限；每次请求的音频时长在 `[-min-ms, -max-ms]` 内均匀随机，负载按 8 bytes/ms 生成。
- 延迟：`Transcribe` 调用前后的客户端 wall time，含序列化、网络、服务端排队与处理；百分位只统计成功请求，线性插值，n<2 时退化为该值。
- 失败率：`failed / (ok + failed)`。`ResourceExhausted` 计入 failed，同时单列 `resource_exhausted`，用于区分“过载保护生效”与真实故障（如 `Unavailable`）。
- 中断：SIGINT/SIGTERM 后在途 `Canceled` 计入 `aborted`，不进入失败率分母，仍打印 partial 结果。
- 吞吐：`sent/elapsed` 与 `ok/elapsed`，elapsed 为发起窗口加尾部排空时间。
- worker 分布：按成功响应的 `response.worker` 计数，空值记为 `(unset)`。
- `skipped` 不是失败：该 tick 没有空闲槽位，请求从未发出。
