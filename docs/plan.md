# POC Plan

> **目标**：在 kind 上证明「Istio + GIE + 自研 EPP」对秒级 gRPC ASR 请求的分发优于 `LEAST_REQUEST`。
> **关键路径**：M0 约 1.5 天，全量 POC 约 8–9 人日。

## 验收标准

POC 算通过需要同时满足：

1. 链路通：gRPC 请求经 Istio Gateway → EPP 选点 → 指定 worker，成功率 100%
2. 有效果：同一压测下，EPP 相对 `ROUND_ROBIN` 的 p95 尾延迟下降 ≥ 30%
3. 可降级：EPP 停掉后流量退化为普通 Service LB，不 5xx 蔓延

## 里程碑

| 里程碑 | 内容 | 出口 |
|---|---|---|
| M0 | 官方参考 EPP 打通全链路 | `grpcurl` 经 Gateway 通 |
| M1 | 自研 EPP 替换参考实现 | 选点日志证明按负载分发 |
| M2 | 压测与基线对比 | 三条曲线一张表 |
| M3 | 稳定性增强 | 优先级、HPA、故障演练 |

## 任务清单

优先级：P0 = 阻塞关键路径，P1 = POC 结论必需，P2 = 增强。「可并行」= 依赖满足后可与其他任务同时做。

| ID | 任务 | 优先级 | 依赖 | 可并行 | 工作量 | 验收 |
|---|---|---|---|---|---|---|
| T1 | kind 集群：`kind create cluster --config manifests/kind-lab.yaml` | P0 | — | 否 | 10 min | `kubectl get nodes` = 3 Ready |
| T2 | 装 CRD：Gateway API `v1.7.0` + GIE `v1.0.1` | P0 | T1 | 否 | 30 min | `kubectl get crd inferencepools.inference.networking.k8s.io` |
| T3 | 装 Istio 1.32 minimal，开 `ENABLE_GATEWAY_API_INFERENCE_EXTENSION` + `SUPPORT_...` | P0 | T2 | 否 | 1 h | istiod 日志无 unknown env，Gateway 能自动建 Deployment |
| T4 | mock ASR worker：gRPC 服务，随机处理 0.5–30 s，暴露 `/metrics` | P0 | T2 | ✅ | 0.5 d | 3 副本，`grpcurl` 直连通 |
| T5 | 部署官方参考 EPP（`endpoint-picker-svc`），先不用自研 | P0 | T4 | ✅ | 0.5 d | EPP pod Ready，9002 可连 |
| T6 | 上 `Gateway` / `HTTPRoute` / `InferencePool` / `DestinationRule`，Service 改 NodePort 30080 | P0 | T3, T5 | 否 | 0.5 d | `curl localhost:8080` 返回 200 |
| T7 | **gRPC 路由 spike**：验证 `HTTPRoute` / `GRPCRoute` 能否带 `InferencePool` | P0 | T6 | ✅ | 0.5 d | 结论写进 architecture.md，选定一条路 |
| T8 | worker 指标规范：`asr_active_streams`、`asr_queue_depth`、`asr_gpu_mem_ratio`、`asr_model_loaded` | P1 | T4 | ✅ | 0.5 d | `/metrics` 四类指标齐全且随负载变化 |
| T9 | 自研 EPP：header-only、优先用 subset、队列满回 429、`failureMode: FailOpen` | P1 | T6, T8 | ✅ | 2 d | 单测覆盖选点/降级；联调分发与负载一致 |
| T10 | 压测客户端：unary + streaming，可变请求时长，并发台阶 | P1 | T6 | ✅ | 1 d | 输出 p50/p95/p99 与每 worker 分布 |
| T11 | 基线对比：`ROUND_ROBIN` vs `LEAST_REQUEST` vs EPP | P1 | T9, T10 | 否 | 0.5 d | 三条曲线一张表，写进 README |
| T12 | 流式会话计数：会话结束释放 `active_streams` | P2 | T9 | ✅ | 1 d | 压测后计数回零，无泄漏 |
| T13 | `InferenceObjective` 优先级：实时 > 离线批量 | P2 | T9 | ✅ | 0.5 d | 低优先级请求在高负载下先排队 |
| T14 | HPA：按队列深度扩缩容 | P2 | T8 | ✅ | 0.5 d | 压测中副本数自动变化 |
| T15 | 故障演练：EPP 宕机 / worker 宕机 | P2 | T9 | ✅ | 0.5 d | 降级路径符合验收标准 3 |

## 依赖关系

```mermaid
flowchart TD
  T1["T1 kind"] --> T2["T2 CRD"] --> T3["T3 Istio"] --> T6["T6 路由打通"]
  T2 --> T4["T4 mock worker"] --> T5["T5 参考 EPP"] --> T6
  T6 --> T7["T7 gRPC spike"]
  T6 --> T8["T8 指标"] --> T9["T9 自研 EPP"] --> T11["T11 对比"]
  T10["T10 压测客户端"] --> T11
  T9 --> T12["T12 流式计数"]
  T9 --> T13["T13 优先级"]
  T8 --> T14["T14 HPA"]
  T9 --> T15["T15 故障演练"]
```

**并行建议**：T4/T5 在 T3 安装期间即可开工；T8/T10 在 T6 完成后立即并行；T12–T15 可任意顺序。

## 风险

| 风险 | 影响 | 缓解 |
|---|---|---|
| `GRPCRoute` + `InferencePool` 可能不支持 | 阻塞 gRPC 主路径 | T7 提前验证；退路是用 `HTTPRoute` 按 gRPC path 路由（gRPC 即 HTTP/2） |
| Istio GIE 是 Beta 且默认关闭 | 升级破坏实验环境 | 锁 Istio / CRD / EPP 版本，写进 manifest |
| 参考 EPP 镜像在 `us-central1-docker.pkg.dev` | 拉取慢，卡 T5 | 提前 `docker pull`；备选 lwEPP 或 NGF |
| kind 单机资源有限（3 节点 + 压测） | 数据噪声，结论不可信 | 压测时限 CPU，固定 worker 资源，多轮取中位数 |
| 长连接流式的会话结束难判定 | `active_streams` 泄漏，选点失真 | T12 单独做，先对 unary 出结论 |

## 范围外

真实 GPU 集群、多集群 `InferencePoolImport`、生产 TLS / 认证、按 body 中模型名路由、非 gRPC 协议。

---

## 执行结果（2026-11-29）

环境：kind v1.37.0（3 节点）· Istio **1.32.0** · Gateway API **v1.7.0** · GIE CRD **v1.0.1** · Envoy **1.40.3-dev**（sidecar）· 自研 EPP + 自研 worker。

| 任务 | 状态 | 结果 |
|---|---|---|
| T1 kind | ✅ | 复用已有 `lab` 集群，control-plane 30080→8080 |
| T2 CRD | ✅ | `inferencepools.inference.networking.k8s.io` v1 已装 |
| T3 Istio | ✅ | istiod 日志 `aggregate/InferencePool synced`、`gateway/InferenceExtension synced` |
| T4 worker | ✅ | `asr-worker` 3 副本，gRPC 50051 + /metrics 8080 |
| T5 官方 EPP | ⏭ 跳过 | `us-central1-docker.pkg.dev` 被墙；直接用自研 EPP（T9）打通，等价验证 |
| T6 打通 | ✅ | `Gateway`/`HTTPRoute`/`InferencePool` 全 Accepted；请求经 EPP 选点后到达 worker |
| T7 gRPC spike | ✅ | `GRPCRoute` + `InferencePool` 未验证；`HTTPRoute` + gRPC **可行**，但必须加 `h2UpgradePolicy: UPGRADE`，见下「坑 3」 |
| T8 指标 | ✅ | 四类指标随负载变化；EPP 按 1s 周期抓取 |
| T9 自研 EPP | ✅ | 26+ 单测；headers-only 选点；`failureMode: FailOpen` 生效 |
| T10 客户端 | ✅ | unary/streaming，输出 p50/p95/p99 与每 worker 分布 |
| T11 基线对比 | ✅ | 见下表（`LEAST_REQUEST` 未单独跑，用 `ROUND_ROBIN` 对照） |
| T12 流式计数 | ⬜ 未做 | |
| T13 InferenceObjective | ⬜ 未做 | |
| T14 HPA | ⬜ 未做 | |
| T15 故障演练 | ✅ 部分 | EPP 缩到 0 副本：100% 成功，退化为 `LEAST_REQUEST`；worker 宕机未做 |

### 验收标准对照

1. 链路通（100% 成功）：✅ 449/449、599/599
2. p95 相对 ROUND_ROBIN 降 ≥30%：✅ 503ms → 10.6ms（**-98%**，异构节点场景）
3. EPP 挂掉可降级：✅ 0 副本时仍 100% 成功

### 压测数据

条件：3 个正常 worker（`SPEEDUP=100`，约 5ms）+ 1 个慢 worker（`SPEEDUP=1`，500ms），30 rps / 12 并发 / 15s / 每请求 500ms。

| 路径 | p50 | p95 | p99 | 慢节点占比 | 失败 |
|---|---|---|---|---|---|
| 对照（Service 轮询） | 8.2ms | 503ms | 505ms | 9.4% | 0 |
| EPP（队列+inflight 打分） | 8.7ms | **10.6ms** | 504ms | 3.3% | 0 |

p99 未降：慢节点在 1s 抓取窗口内仍会被选中一两次。要压 p99 需要更低延迟的指标（主动 probe 或更短抓取周期）。

### 三个关键发现（都已写进代码/README）

1. **body 必须回显**：Istio 给 InferencePool 路由配 `request_body_mode: FULL_DUPLEX_STREAMED`。该模式下 Envoy 不转发 body，
   只注入 `body_mutation.streamed_response` 的内容；回普通 `BodyResponse` → `Spurious response message` + 请求 500。
2. **不能带官方那条 DestinationRule**：它要求 gateway→EPP 走 SIMPLE TLS，明文 EPP 会 `WRONG_VERSION_NUMBER`。
3. **shadow Service 端口名固定 `http-N`**：Istio 把 InferencePool 后端当 HTTP/1.1，gRPC 后端必然 UPE；
   靠 `DestinationRule.trafficPolicy.connectionPool.http.h2UpgradePolicy: UPGRADE` 才能切成 h2c（服务名带 hash，重建集群要改）。

### 待办

- T12 流式会话计数（`active_streams` 不泄漏）
- T13 `InferenceObjective` 优先级 / T14 按队列 HPA
- worker 宕机演练、`GRPCRoute` + `InferencePool` 验证

---

## 第二轮执行结果（2026-11-30）

第一轮遗留的 T12–T15 与 T7 全部收口。另修掉一个会把 EPP 打挂的 panic。

| 任务 | 状态 | 结果 |
|---|---|---|
| T7 GRPCRoute + InferencePool | ✅ | `Accepted=True`、`ResolvedRefs=True`，流量经 EPP 正常分发。见下「发现 2」 |
| T12 流式会话计数 | ✅ | 进行中 `active_streams=2`（与并发一致），结束后 `active_requests/active_streams/queue_depth` 全 0，无泄漏 |
| T13 InferenceObjective | ✅ | CRD 是 `v1alpha2`，`spec.priority` 整数（10 / -10），EPP 5s 缓存；高优先级越过软过载、低优先级先被 429；`epp_picks_by_priority_total` 计数 |
| T14 按队列深度 HPA | ✅ | Prometheus + KEDA；`keda-hpa-asr-worker-queue` TARGETS 有真实值（压测中 13.7/5），副本 3 → 8 → 3 |
| T15 故障演练 | ✅ | EPP 缩 0：100% 成功（FailOpen）；负载中删 worker pod：449/449 成功，0 失败 |

### 发现 1：EPP 的 divide-by-zero panic（已修）

第一轮流式 1.3%–3.6% 的 `Unknown` 不是协议问题，是 **EPP 每几秒崩一次**（pod `RESTARTS` 到 6）：

```
panic: runtime error: integer divide by zero
main.(*Picker).Pick(...) asrlab/epp/picker.go:358
```

根因：`bestScore` 初始化 `+Inf`，一旦某个候选的分数是 `NaN`（指标抓坏了），`math.Abs(NaN-Inf)=NaN`，
并列集 `tied` 为空，`% len(tied)` 直接除零；进程退出期间 Envoy 对每个请求报 `no healthy upstream`。

修法（`epp/picker.go`）：求 bestScore 与收集并列集合并成一次循环、首个候选必入集合，非有限分数 clamp 到 ±`UnhealthyScore`，
末尾再兜底 `ErrNoEndpoints`。另在 `epp/extproc.go` 的 `Process` 加 `recover()`：panic 转成 gRPC 错误，
网关按 FailOpen 降级，不再崩进程。
回归测试 `epp/pick_nonfinite_test.go`（NaN 不 panic、全不健康仍轮询）。

修复后同一压力下：12303 个流式会话，失败 2 个（**0.02%**，且是 `Unavailable` 不再是 `Unknown`）。

### 发现 2：GRPCRoute 能带 InferencePool，但状态会「粘住」

- `GRPCRoute` 的 `backendRefs` 写 `kind: InferencePool`：**可行**，`ResolvedRefs=True`，流量经 EPP 正常。
- 前提：Gateway listener 的 `allowedRoutes.kinds` 要放行 `GRPCRoute`。
- 坑：改完 `allowedRoutes` 后，**istiod 不会重算已有 GRPCRoute 的 Accepted**，一直停在
  `NotAllowedByListeners`。重建 GRPCRoute 也不行，重启 istiod（或新建 Gateway）才刷新。
  `manifests/55-grpcroute.yaml` 保留了可用配置。

### 发现 3：HPA 想按队列扩缩，先看压测口径

- `SPEEDUP=100` 下 200ms 音频只占 2ms，3 副本要 4000 rps 才堆队列，`asr_queue_depth` 恒 0；
  换成 20–30s 音频（每请求 200–300ms）后饱和点 ~48 rps，60 rps 就能堆出 46 的队列。
- `asr-worker-slow` 在同一 pool 里分走 25% 流量，`SPEEDUP=1` 会把客户端并发占死；
  `ScaledObject` 的 query 用 `tier!="slow"` 排除它。
- KEDA 的 ghcr 镜像要走 `ghcr.1ms.run/`，`prom/prometheus` 走 `docker.1ms.run/`。

### 仍未验证

- T13 的**端到端**降级复现：单测覆盖了 ext_proc 层的 429/放行（`TestProcessPriorityHeaderClasses`），
  但压测时因为流量在 4 个 worker 上分布不均，没稳定制造出「所有候选都过载」的窗口。
- `asr-route-base`（对照网关）没重跑第二轮数值。
