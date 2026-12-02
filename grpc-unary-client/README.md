# grpc-unary-client

按固定速率压测 `asr.v1.AsrService/Transcribe` 的命令行客户端。它只在自己的
`-concurrency` 个在途槽位内发请求，实测速率不会超过 `-rps`；结束时输出成功/失败
（按 gRPC code）、吞吐、p50/p95/p99 和按 `response.worker` 的分布。

## 构建

```bash
cd /Users/jeffwang/Documents/Projects/IstioInferenceLB
source ./env.sh
go build -o /tmp/uclient ./grpc-unary-client
```

## 快速开始

```bash
# 本机 worker，20 rps 跑 60 秒
/tmp/uclient -addr localhost:50051 -rps 20 -concurrency 8 -duration 60s

# 短音频高并发：300 rps，32 并发，只看 5 分钟
/tmp/uclient -addr localhost:50051 -rps 300 -concurrency 32 -duration 5m -min-ms 500 -max-ms 1500

# TLS（-insecure=false 时按 addr 的 host 做 SNI 校验）
/tmp/uclient -addr worker.default.svc:50051 -insecure=false
```

## 参数

| flag | 默认值 | 含义 |
|---|---|---|
| `-addr` | `localhost:50051` | worker 的 gRPC 地址，支持 `dns:///host:port` |
| `-rps` | `20` | 目标速率（支持小数），实际发出速率恒 ≤ 该值 |
| `-concurrency` | `8` | 在途请求槽位数；槽位全忙时该 tick 被丢弃并计入 skipped |
| `-duration` | `60s` | 压测窗口 |
| `-min-ms` / `-max-ms` | `500` / `8000` | 每次请求的合成音频时长，区间内均匀随机 |
| `-model` | `whisper-large-v3` | 写入 `TranscribeRequest.model` |
| `-insecure` | `true` | 明文 gRPC；设 `-insecure=false` 走 TLS |
| `-json` | `false` | 只向 stdout 打一行 JSON，便于脚本对比 |

## 输出示例

```text
target      localhost:55051 (insecure=true) model=whisper-large-v3
offered     20.0 rps, concurrency 8, duration 10s
elapsed     10.00s
sent        199 (skipped 0: slots busy)
result      ok 199 (100.00%), failed 0 (0.00%)
throughput  19.90 req/s sent, 19.90 req/s ok
resource_exhausted 0
latency(ok) n=199 mean=41.83ms p50=42.33ms p95=78.14ms p99=80.96ms
errors      none
worker distribution (ok responses):
  WORKER         COUNT  SHARE
  mock-worker-b  67     33.67%
  mock-worker-a  66     33.17%
  mock-worker-c  66     33.17%
```

worker 过载时的失败分组（`ResourceExhausted` 同时单列）：

```text
result      ok 108 (72.48%), failed 41 (27.52%)
resource_exhausted 21
errors by gRPC code:
  CODE               COUNT  SHARE
  ResourceExhausted  21     14.09%
  Unavailable        20     13.42%
```

## JSON 输出

```bash
/tmp/uclient -addr localhost:50051 -duration 10s -json
# {"addr":"localhost:50051",...,"sent":199,"ok":199,"failed":0,
#  "failure_rate":0,"resource_exhausted":0,"errors":{},
#  "throughput_rps":19.9,"latency_ms":{"count":199,"p50":42.33,"p95":78.14,"p99":80.96},
#  "workers":{"worker-a":{"count":67,"share":0.337}}, ...}
```

常用 jq：

```bash
/tmp/uclient -json | jq -c '{ok,failed,failure_rate,p95:.latency_ms.p95}'
/tmp/uclient -json | jq -r '.workers | to_entries[] | "\(.key) \(.value.count)"'
```

顶层字段：`sent`/`skipped`/`ok`/`failed`/`aborted`/`failure_rate`/`resource_exhausted`/
`errors`/`throughput_rps`/`success_rps`/`latency_ms{count,mean,p50,p95,p99}`/
`workers{count,share}`/`interrupted`。口径见 [architecture.md](architecture.md)。

## 注意

- `skipped` 不是失败：它表示该 tick 没有空闲槽位，请求从未发出；调大 `-concurrency`
  或降低 `-rps` 可以消除。
- Ctrl-C / SIGTERM 会取消在途请求并照常打印 partial 结果，被取消的请求计入 `aborted`，
  不计入失败率。
