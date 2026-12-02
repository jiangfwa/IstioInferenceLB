# grpc-streaming-client

针对 `asr.v1.AsrService/StreamTranscribe`（双向流）的并发压测客户端。启动
`-streams` 条并发会话，每条会话发送 `-chunks` 个音频 chunk 并等待服务端的 final
chunk；会话在 `-duration` 窗口内不断重复，统计首包延迟、端到端时长、百分位和按
`worker` 的分布。

## 构建

```bash
cd /Users/jeffwang/Documents/Projects/IstioInferenceLB
source ./env.sh
go build -o /tmp/sclient ./grpc-streaming-client
```

## 快速开始

```bash
# 10 条并发流，每流 20 × 500ms chunk，跑 60 秒
/tmp/sclient -addr localhost:50051 -streams 10 -duration 60s

# 模拟真实推流节奏（每 500ms 发一个 chunk）
/tmp/sclient -streams 10 -chunk-ms 500 -chunks 20 -realtime

# 更长的会话：每流 100 个 chunk
/tmp/sclient -streams 24 -chunks 100 -chunk-ms 200 -duration 5m
```

## 参数

| flag | 默认值 | 含义 |
|---|---|---|
| `-addr` | `localhost:50051` | worker 的 gRPC 地址，支持 `dns:///host:port` |
| `-streams` | `10` | 并发双向流数量（常驻，会话结束后立刻开下一条） |
| `-duration` | `60s` | 压测窗口；窗口结束后不再开新会话 |
| `-chunk-ms` | `500` | 每个 chunk 的合成音频时长，负载按 8 bytes/ms 生成 |
| `-chunks` | `20` | 每条会话发送的 chunk 数 |
| `-insecure` | `true` | 明文 gRPC；设 `-insecure=false` 走 TLS |
| `-json` | `false` | 只向 stdout 打一行 JSON |
| `-realtime` | `false` | 按 `-chunk-ms` 的节奏发送，模拟实时音频；默认全速发送 |
| `-stream-timeout` | `30s` | 单条会话的超时上限；0 表示只受运行窗口约束 |

## 输出示例

```text
target      localhost:55051 (insecure=true)
offered     10 streams, 10s, 20 chunks x 500ms per session (realtime=false)
elapsed     10.06s
sessions    890 total, ok 890 (100.00%), failed 0 (0.00%)
traffic     17800 chunks sent, 18690 transcript chunks received, 88.44 sessions/s
first-byte  n=890 mean=7.25ms p50=7.23ms p95=7.93ms p99=8.29ms
e2e         n=890 mean=113.04ms p50=112.94ms p95=114.67ms p99=121.07ms
errors      none
worker distribution (ok sessions):
  WORKER         COUNT  SHARE
  mock-worker-a  297    33.37%
  mock-worker-c  297    33.37%
  mock-worker-b  296    33.26%
```

`-realtime` 下会话仍在运行窗口结束时未完成，会计入 `aborted` 而不是失败：

```text
sessions    30 total, ok 20 (100.00%), failed 0 (0.00%), aborted 10 (still open when the run ended)
```

## JSON 输出

```bash
/tmp/sclient -addr localhost:50051 -duration 10s -json
# {"addr":"localhost:50051","streams":10,"sessions":890,"ok":890,"failed":0,
#  "aborted":0,"failure_rate":0,"chunks_sent":17800,"transcripts_recv":18690,
#  "first_byte_ms":{"count":890,"p50":7.23,"p95":7.93},"e2e_ms":{...},
#  "workers":{"worker-a":{"count":297,"share":0.334}}, ...}
```

常用 jq：

```bash
/tmp/sclient -json | jq -c '{sessions,failed,fb_p95:.first_byte_ms.p95,e2e_p95:.e2e_ms.p95}'
```

## 指标口径

- **首包延迟**：从创建流到收到第一个 `TranscriptChunk` 的耗时，只统计成功会话。
- **端到端时长**：从创建流到收到 `final=true` chunk 的耗时，只统计成功会话。
- **百分位**：线性插值（numpy 默认口径）。
- **失败率**：`failed / (ok + failed)`；`aborted` 是窗口结束/收到信号时仍未完成的
  会话，不计入失败率。
- 每个成功会话必须收到 final；服务端提前关流（EOF 无 final）记为 `EOF` 失败。
- 失败后会退避 100ms 再开新会话，避免对已经挂掉的服务端空转。
