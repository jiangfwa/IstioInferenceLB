# EPP：ASR 推理网关的 Endpoint Picker

这是一个 Go 实现的 Envoy `ext_proc` 服务。网关在每个请求的 **request headers** 阶段调用它，它从 InferencePool 的 Pod 中选一个 worker，把 `ip:port` 同时写入请求头和 dynamic metadata，Envoy 再按该地址转发。

选点只发生在 **request headers** 阶段；body 不参与任何解析。Envoy 若以 FULL_DUPLEX_STREAMED 模式下发 body chunk，EPP 只做原样回显以保持流同步，不检查内容（见 `extproc.go`）。

## 文件

| 文件 | 作用 |
| --- | --- |
| `main.go` | 参数、启动 gRPC / metrics、优雅退出 |
| `extproc.go` | `ExternalProcessorServer.Process`，subset 解析与响应构造 |
| `picker.go` | endpoint 注册表、打分、过载判断、inflight 计数 |
| `discovery.go` | 调 K8s API 读 InferencePool + Pod，5s 刷新 |
| `scrape.go` | 每秒抓 worker `:8080/metrics` |
| `metrics.go` | EPP 自身 Prometheus 指标 |
| `objectives.go` | InferenceObjective 优先级缓存（5s 刷新） |
| `priority.go` | 优先级 header 解析、阈值和 `PickWithPriority` |
| `picker_test.go` | 打分、并列、subset、过载单测 |
| `extproc_test.go` | 协议响应与 body 回显的行为测试 |
| `priority_test.go` | 优先级映射、缓存和 429/高优先级选点测试 |
| `discovery_test.go` | 用 httptest 模拟 K8s API 的发现测试 |
| `Dockerfile` | 基于本地 `busybox:1.36` 的运行镜像 |

## 快速开始

```bash
cd /Users/jeffwang/Documents/Projects/IstioInferenceLB
source ./env.sh

go build -o /tmp/epp ./epp
/tmp/epp --port=9002 --metrics-port=9090 --log-level=debug
```

另开终端：

```bash
curl -s http://127.0.0.1:9090/metrics | grep '^epp_'
curl -s http://127.0.0.1:9090/healthz
```

没有 K8s 时不会崩：discovery 会记录一条 `endpoint discovery failed; keeping last known endpoints`，进程继续提供 gRPC 和 metrics。此时如果请求不带 subset，会返回 503；带了合法 subset 仍可正常选点。

```bash
# 只验证协议、完全关闭 discovery
/tmp/epp --pool-name= --log-level=debug
```

### 测试与验收

```bash
source ./env.sh
go build -o /tmp/epp ./epp
go vet ./epp
go test ./epp
# 可选：并发检查
go test -race ./epp/...
```

## 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--port` | `9002` | ext_proc gRPC 监听端口 |
| `--metrics-port` | `9090` | `/metrics` 与 `/healthz` 端口 |
| `--pool-name` | `asr-pool` | InferencePool 名；空字符串关闭 discovery |
| `--pool-namespace` | `asrlab` | Pool 所在 namespace；空则读 serviceaccount namespace |
| `--scrape-interval` | `1s` | worker metrics 抓取间隔 |
| `--discovery-interval` | `5s` | Pool/Pod 重新列举间隔 |
| `--overload-queue` | `48` | 队列深度超过该值即视为过载（严格大于） |
| `--w-queue` | `2` | 队列权重 |
| `--w-active` | `2` | active requests + streams 权重 |
| `--w-gpu` | `1` | GPU 显存比例权重 |
| `--w-model` | `10` | model 未加载惩罚权重 |
| `--kube-api` | 空 | 覆盖 K8s API 地址；默认用集群内 service 环境 |
| `--kube-token-file` | 空 | 覆盖 SA token 路径 |
| `--kube-ca-file` | 空 | 覆盖 SA CA 路径 |
| `--log-level` | `info` | `debug` / `info` / `warn` / `error` |

四个权重也可用环境变量指定，命令行 flag 优先：

```bash
EPP_W_QUEUE=2 EPP_W_ACTIVE=2 EPP_W_GPU=1 EPP_W_MODEL=10 /tmp/epp
```

## 协议

### 入口：request headers

网关把候选子集放在 filter metadata 里，标准位置是：

```yaml
filter_metadata:
  envoy.lb.subset_hint:
    x-gateway-destination-endpoint-subset:
      - 10.0.0.7:50051
      - 10.0.0.8:50051
```

为了兼容不同网关版本，代码不假设固定的 namespace：它会深度遍历 `metadata_context.filter_metadata` 的所有 namespace 找这个 key；找不到再查 request attributes；最后才查同名请求头。key 存在即表示“subset 模式”，即使值为空。

### 出口：header + dynamic metadata

选中 `10.0.0.7:50051` 后，request-headers 阶段的响应会：

1. 用 `OVERWRITE_IF_EXISTS_OR_ADD` 设置请求头：

   ```http
   x-gateway-destination-endpoint: 10.0.0.7:50051
   ```

2. 写入 dynamic metadata，值完全相同：

   ```json
   {
     "envoy.lb": {
       "x-gateway-destination-endpoint": "10.0.0.7:50051"
     },
     "x-gateway-destination-endpoint": "10.0.0.7:50051"
   }
   ```

`envoy.lb` 嵌套是 GIE 规范形式；顶层平铺别名是为了让只读顶层 key 的日志/策略也能直接拿到值。**两处 metadata 与请求头三者的字符串必须一致**。

3. 不返回 `ModeOverride`：Istio 的 ext_proc filter 配置了 `allow_mode_override=false`，模式由 Envoy 侧决定；返回它会破坏兼容性。

### 阶段处理

| ext_proc 阶段 | 行为 |
| --- | --- |
| request headers | 解析 subset / objective → 选点 → 设置 header + metadata |
| response headers | 对本次 stream 选中的 endpoint 做 inflight 减计数，返回空 `HeadersResponse` |
| request body | 原样回显 `body_mutation.streamed_response`，不解析内容（FULL_DUPLEX_STREAMED 必需） |
| response body | 原样回显，保持流同步 |
| trailers | 回空 trailers response |
| ObservabilityMode | 直接跳过，不应答 |

如果 stream 在 response headers 之前断开，`defer` 会补一次 `Release`，避免 inflight 泄漏。

### 失败语义

| 情况 | 结果 |
| --- | --- |
| subset 不存在，且 discovery 没有任何 endpoint | `ImmediateResponse` 503 |
| subset 存在但为空 / 全部条目非法 | 503，不回退到全量 pool |
| 所有候选都健康，queue 全部 `> --overload-queue`，且请求不是高优先级 | 429 |
| 低优先级（`<= -10`）且所有候选都过载 | 429 |
| 高优先级（`>= 10`），但所有候选 `queue >= 2 × --overload-queue` | 429（硬上限） |
| objective 不存在或缓存未命中 | 按 normal priority（0）处理 |
| discovery 暂时不可用，但之前有结果 | 保留上次 endpoint，继续服务 |
| 某 endpoint metrics 抓取失败 | 该 endpoint 分数记为极大值；不是 429 |
| subset 中的 endpoint 尚未被 discovery 收录 | 以极大分数参与比较，仍可被选中 |
| 裸 IP（没有端口）出现在 subset | 丢弃该条；无法确定 targetPort 时不猜端口 |

503 / 429 使用 `ImmediateResponse`，body 和 `Details` 都是同一段纯文本错误信息。

## 选点

每个 endpoint 维护一份快照：

```text
(ip, port, queue_depth, active_requests, active_streams, gpu_mem_ratio, model_loaded)
```

基础分数严格按 `CONTRACTS.md`：

```text
score = 2.0 * (queue_depth / 64)
      + 2.0 * (active_requests + active_streams) / 16
      + 1.0 * gpu_mem_ratio
      + 10.0 * (1 - model_loaded)
```

- 取分数最低者。
- 分数相同（差值在 `tieEpsilon` 内）时，把候选按 `ip:port` 排序，再用原子 round-robin 指针轮转。排序保证轮转顺序可复现，轮转避免所有流量固定压到字典序最小的一台。例如 `10.0.0.10:50051` 与 `10.0.0.2:50051` 会交替被选中。
- `model_loaded` 为 false 时直接背 10 分惩罚，避免把请求送到还没加载模型的 worker。
- 过载判断是 `Healthy && queue_depth > overload_queue`，即 48 本身不算过载。
- `effectiveScore` 会用 `max(worker 上报的 active, EPP 本地 inflight)` 代替公式里的 active 项：scrape 有 1s 窗口，慢 worker 可能暂时看起来空闲；本地计数更及时。response headers 阶段减计数，避免 inflight 泄漏。

## 优先级（InferenceObjective）

客户端可以带请求头（gRPC metadata 会转成 header）：

```http
x-gateway-inference-objective: asr-realtime
```

EPP 从 K8s 读取 `InferenceObjective` 的 `spec.priority` 原值：

- `>= 10`：high。可以越过软过载线 `queue > --overload-queue`，但 `queue >= 2 × --overload-queue` 的 endpoint 会被排除；所有候选都被排除时返回 429，避免把 worker 打爆。
- `<= -10`：low。所有候选都过载时直接返回 429，把排队压力交回网关，而不是继续占 worker 槽位。
- 其他值：normal，行为与未引入优先级时完全一致。

映射细节：

- 每 5s 调 `/apis/inference.networking.x-k8s.io/v1alpha2/namespaces/<ns>/inferenceobjectives` 刷新；失败时保留上一次的 map。
- 只使用 CR 里的 `spec.priority`，不根据名字猜；header 缺失、objective 不存在或缓存未命中都按 0 处理。
- 硬上限由 `--overload-queue` 推导：`hardQueueMultiplier = 2.0`，当前默认 96；没有新增 flag，避免部署参数分叉。
- `--pool-name` 为空时（本地无 K8s 模式）objective cache 也关闭，所有请求按 normal 处理。

新增指标 `epp_picks_by_priority_total{priority="high|normal|low"}`，按请求优先级统计选点尝试（包含 429）。

## Discovery

- Token：`/var/run/secrets/kubernetes.io/serviceaccount/token`，每个请求重新读取，支持 token 轮换。
- CA：`/var/run/secrets/kubernetes.io/serviceaccount/ca.crt`。
- API 地址：`KUBERNETES_SERVICE_HOST` + `KUBERNETES_SERVICE_PORT`，否则 `https://kubernetes.default.svc`。
- 每 5 秒：
  1. `GET /apis/inference.networking.k8s.io/v1/namespaces/<ns>/inferencepools/<name>`
     - `spec.selector.matchLabels` → 排序后的 `k=v,...`
     - `spec.targetPorts[0].number`（兼容旧字段 `targetPortNumber`）
  2. `GET /api/v1/namespaces/<ns>/pods?labelSelector=...`
     - 只保留 `phase=Running`、`Ready=True`、有 `podIP`、无 `deletionTimestamp` 的 Pod
  3. 去重、排序后原子替换 Registry。
- 任何一步失败：记录日志并保留上次结果；失败原因变化时 WARN，重复同一失败降为 DEBUG，恢复时 INFO。
- InferenceObjective 缓存复用同一套 SA 认证，额外读 `/apis/inference.networking.x-k8s.io/v1alpha2/namespaces/<ns>/inferenceobjectives`；RBAC 需要 `inferenceobjectives` 的 `get/list/watch`。
- 只需要 `get/list/watch` 权限；实现只用 `net/http` + `encoding/json`，**没有 client-go**。

注意：`targetPorts` 是网关转发端口（本仓库是 `50051`），与 worker 的 metrics 端口 `8080` 是两回事。

## Scrape

每秒并发抓取（并发上限 32）：

```text
http://<podIP>:8080/metrics
```

解析以下指标，带 label 的多条序列取最大值：

- `asr_queue_depth`（必需，缺失即判定抓取失败）
- `asr_active_requests`
- `asr_active_streams`
- `asr_gpu_mem_ratio`
- `asr_model_loaded`（任一序列 > 0.5 视为已加载）

单次超时取 `min(0.8 * interval, 800ms)`，最低 50ms。抓取失败会：

1. `epp_scrape_failures_total++`
2. 把 endpoint 标记为不健康，分数变为 `1e9`
3. 只在 healthy → unhealthy 跳变时打 WARN，避免日志刷屏

## 指标

`:9090/metrics`：

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `epp_picks_total` | counter | 成功选点次数 |
| `epp_pick_errors_total` | counter | 选点失败次数（含 503/429） |
| `epp_scrape_failures_total` | counter | worker metrics 抓取失败次数 |
| `epp_picks_by_priority_total{priority}` | counter | 按 high/normal/low 统计的选点尝试（含 429） |
| `epp_selected_latency_ms` | histogram | 选点耗时（毫秒） |

四个 counter 在启动时就以 0 暴露（优先级 counter 预初始化 high/normal/low 三个标签），方便 Prometheus 直接画图。另有 `GET /healthz` 返回 `ok`，供探针使用。

## Docker

仓库的 Docker build context 是根目录，且本机离线，基础镜像必须已经在本地。`busybox` 没有 Go 工具链，所以先在宿主机交叉编译静态二进制，再 COPY 进镜像：

```bash
cd /Users/jeffwang/Documents/Projects/IstioInferenceLB
source ./env.sh

# Apple Silicon / arm64 集群
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
  go build -trimpath -ldflags='-s -w' -o epp/epp ./epp

docker build --network=none -f epp/Dockerfile -t asrlab/epp:dev .
```

amd64 集群把 `GOARCH` 改成 `amd64`；二进制文件名不同时：

```bash
docker build --network=none \
  --build-arg EPP_BINARY=epp/epp-linux-amd64 \
  -f epp/Dockerfile -t asrlab/epp:dev .
```

镜像：

- `FROM busybox:1.36`（本地已有，不联网拉取）
- 以 UID/GID `65534:65534` 运行
- `EXPOSE 9002 9090`
- 自带 `wget /healthz` HEALTHCHECK
- 入口 `/usr/local/bin/epp`

`epp/epp` 是构建产物，不需要提交到版本库；Dockerfile 默认就找这个路径。

## 设计取舍

1. **空 subset 不回退全量 pool**：GIE 规范要求 subset key 存在时只能从 subset 选；空列表意味着“没有合法候选”，返回 503 比偷偷路由到全量更安全，也能尽早暴露上游配置错误。
2. **subset 里 discovery 尚未收录的地址仍参与选点**：给极大分数，但在 subset 内没有更好候选时仍可选。这样 discovery 的 5s 窗口不会把合法请求打成 503；代价是可能短暂选到没有 metrics 的 endpoint。
3. **metrics 抓取失败不直接 503**：标记为最差但仍可路由，避免监控系统故障引发全站不可用；只有所有候选都健康且队列超阈值时才 429。
4. **选点只看 header，body 只做透传**：body 不参与打分或 subset 解析；FULL_DUPLEX_STREAMED 下必须原样回显 chunk，但绝不检查内容。
5. **metadata 写两份**：规范形式 `envoy.lb` 嵌套 + 顶层平铺别名，值完全一致。多写一个字段的代价很小，兼容性收益大。
6. **裸 IP 不猜端口**：协议条目是 `ip:port`；`8080` 是 metrics 端口，`50051` 才是本仓库的转发端口，猜错会把请求送到错误进程，因此直接丢弃该条。
7. **inflight 参与有效分数**：用 `max(worker active, EPP inflight)` 修正 1s scrape 窗口内的滞后；它不会和 worker 的 active 直接相加，避免同一请求被重复计数。
8. **并列用 round-robin 而不是永远取字典序最小**：固定取最小会把流量钉在一台 worker 上；按地址排序后轮转，既均匀又可复现。
9. **高优先级不是无限放行**：越过软过载线但保留 2× 硬上限，防止高优先级流量把已经严重积压的 worker 打到不可用。

## 本地无 K8s 的预期行为

```bash
/tmp/epp --pool-name=asr-pool --pool-namespace=asrlab --log-level=debug
```

会看到类似：

```text
level=WARN msg="endpoint discovery failed; keeping last known endpoints" ... err="read kube CA /var/run/secrets/kubernetes.io/serviceaccount/ca.crt: no such file or directory"
level=INFO msg="metrics server listening" addr=:9090
level=INFO msg="ext_proc gRPC server listening" addr=[::]:9002 ...
```

进程不退出，`/metrics`、`/healthz` 正常；无 subset 的请求得到 503。
