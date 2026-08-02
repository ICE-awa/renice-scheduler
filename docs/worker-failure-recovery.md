# Worker Pod 崩溃恢复实验

本文定义一个可重复的故障实验，用来验证运行中的 Worker Pod 被强制删除后，
Scheduler 是否能够依靠 PostgreSQL 中的 execution deadline 回收旧 attempt、创建新
attempt，并为新 attempt 分配更大的 fencing token。

脚本位于：

```text
scripts/fault/worker-kill-recovery.sh
```

## 1. 实验验证什么

预期状态路径为：

```text
execution: pending -> scheduled -> running -> pending -> scheduled -> running -> success
attempt 1: scheduled -> running -> timeout
attempt 2: scheduled -> running -> success
```

关键语义：

1. Worker 进程消失不等于数据库立刻知道任务失败。Scheduler 必须等运行 deadline
   到期，才能把无法确认结果的 attempt 1 标记为 `timeout`。
2. recovery loop 将 execution 恢复为 `pending`，并按照
   `retry_backoff_seconds` 设置下一次派发时间。
3. attempt 2 必须获得更大的 fencing token，并由另一个 Ready Worker Pod 执行。
4. 使用相同 `Idempotency-Key` 再次触发时，API 必须返回原 execution，不能创建第二条。

这个实验验证的是 `at-least-once + attempt + fencing token`，不是
exactly-once。旧 Worker 被杀前，HTTP 请求可能已经到达下游。因此实验固定使用 GET；
如果以后改成有副作用的请求，下游必须按 Scheduler 传入的 `Idempotency-Key` 去重。

## 2. 前置条件

- Kubernetes 中已经运行 Scheduler、至少两个 Worker、etcd 和 PostgreSQL。
- 本机能够使用 `kubectl` 访问目标集群。
- 已安装 Bash、`curl`、`jq` 和 GNU `date`。
- 已配置 `ADMIN_API_KEY`。
- 准备一个由自己控制的公网慢接口，并确保响应时间明显长于轮询间隔、短于
`TASK_TIMEOUT_SECONDS`，并返回 `2xx`。

Worker 的 HTTP executor 会拒绝 localhost、内网地址和云元数据地址。不要为实验关闭
SSRF 防护。推荐使用自己的公网测试域名提供约 8-10 秒延迟，并让默认任务超时保持
20 秒。临时使用第三方 delay 服务只能做 smoke test，不能作为最终简历证据。

## 3. 运行实验

脚本默认自动把 `renice-scheduler-api:8080` 转发到本机 `18080`：

```bash
export ADMIN_API_KEY='replace-with-the-cluster-secret'
export TARGET_URL='https://your-controlled-domain.example/delay?seconds=10'
export CONFIRM_WORKER_DELETE=yes

bash scripts/fault/worker-kill-recovery.sh
```

如果 API 已经通过 Ingress 或手动 port-forward 暴露，可以跳过脚本内置转发：

```bash
export API_BASE_URL='https://scheduler.example.com'
export ADMIN_API_KEY='replace-with-the-cluster-secret'
export TARGET_URL='https://your-controlled-domain.example/delay?seconds=10'
export CONFIRM_WORKER_DELETE=yes

bash scripts/fault/worker-kill-recovery.sh
```

可调整参数：

| 环境变量 | 默认值 | 含义 |
| --- | ---: | --- |
| `NAMESPACE` | `renice-scheduler` | Kubernetes namespace |
| `LOCAL_PORT` | `18080` | 自动 port-forward 使用的本机端口 |
| `CONFIRM_WORKER_DELETE` | 无 | 必须显式设为 `yes` 才允许删除 Worker Pod |
| `TASK_TIMEOUT_SECONDS` | `20` | 每次 HTTP attempt 的执行 deadline |
| `RETRY_BACKOFF_SECONDS` | `1` | attempt 超时后的重试退避 |
| `WAIT_TIMEOUT_SECONDS` | `180` | 每个等待阶段的最大秒数 |
| `POLL_INTERVAL_SECONDS` | `1` | 查询 execution 状态的间隔 |
| `API_QUERY_TIMEOUT_SECONDS` | `5` | 单次控制 API 请求及 Pod 删除/确认请求的超时秒数 |
| `OUTPUT_ROOT` | `tmp/fault-worker-recovery` | 本地原始证据目录 |

## 4. 脚本会做什么

1. 创建一个 `max_attempts=2` 的慢 HTTP GET task。
2. 使用唯一 `Idempotency-Key` 手动触发 execution。
3. 通过控制 API 等待 attempt 1 进入 `running`，读取 `worker_id` 和 fencing token。
4. 核对 Pod 的 `app=renice-scheduler-worker` label 后，使用
   `--grace-period=0 --force` 模拟进程崩溃。
5. 等待 recovery loop 产生 attempt 2，并等待 execution 最终成功。
6. 断言 attempt 1 为 `timeout`、attempt 2 为 `success`、fencing token 递增。
7. 断言事件中存在 `attempt_execution_timeout`、`execution_retry_scheduled` 和
   `execution_finished`。
8. 使用相同 `Idempotency-Key` 重放触发请求，确认仍返回原 execution。

脚本只允许删除从运行中 attempt 读取到、且 label 明确匹配 Worker Deployment 的 Pod。
这是破坏性实验，只能在开发或专用实验集群中运行。

本实验只验证新 attempt 的 fencing token 递增，没有主动伪造旧 Worker 的迟到 Result。
“旧 token 无法覆盖新状态”仍由 repository 的条件更新和自动化测试验证；若要形成完整
运行证据，需要另做一次 stale-result 注入实验。

## 5. 证据与阅读方式

每次运行会在 `tmp/fault-worker-recovery/<run-id>/` 生成：

| 文件 | 内容 |
| --- | --- |
| `task.json` | 本次创建的任务快照 |
| `execution-created.json` | 初始 execution |
| `execution-before-kill.json` | 删除 Worker 前的 running attempt |
| `execution-final.json` | 恢复后的 attempts 与完整 event timeline |
| `execution-replay.json` | 相同幂等键的重放结果 |
| `summary.json` | Worker、fencing token、时间点和恢复耗时摘要 |

从发出 Worker Pod 删除请求开始，execution 进入异常终态、等待超时、断言失败、临时
命令错误或中断信号都会先写入 `execution-final.json` 和 `summary.json`，再以非零状态
退出。终态轮询会容忍单次控制 API 故障，并持续重试到整体等待期限。此时
`summary.json` 的 `outcome` 为 `failed`，并通过 `failure_reason` 记录失败原因，同时
保留最后观察到的 attempt 和 recovery event，避免异常实验反而丢失诊断证据。

如果取证时控制 API 仍不可用，两个文件也会照常生成，并使用
`detail_unavailable: true` 与 `detail_error` 明确说明 execution 详情缺失；
失败摘要使用临时文件生成并原子替换；详细摘要转换失败时会退化为
`summary_fallback: true` 的最小摘要，并在 `summary_generation_error` 中保留原因，避免
留下空的 `summary.json`。

`pod_delete_confirmed` 表示删除命令成功，或旧 Pod UID 已确认删除、进入终止状态或被
替换。`pod_delete_state` 会进一步区分 `delete_accepted`、`confirmed_absent`、
`confirmed_terminating`、`confirmed_replaced`、`not_deleted` 和 `unknown`。因此即使
删除请求超时，也能区分“故障已经发生”“确认没有删除”和“当前无法确认”。前四种
状态表示故障已经发生，脚本会继续观察 recovery；`not_deleted` 和 `unknown` 会保存
失败证据并退出。

重点检查 `summary.json`：

```text
killed_worker.id != retry_worker_id
fencing_token.attempt_2 > fencing_token.attempt_1
assertions 中四项均为 true
```

再检查 `execution-final.json`，确认恢复事件的 `from_status`、`to_status` 与两条
attempt 的时间线一致。原始文件位于已被 Git 忽略的 `tmp/`，提交报告前只摘录脱敏后的
必要字段，不要提交 API Key、完整 Pod 配置或无关日志。

## 6. 实测记录

### 6.1 实验环境

| 项目 | 实测值 |
| --- | --- |
| 实验时间 | 2026-07-31 05:22:06 - 05:22:54 UTC |
| Git commit | `a1c6be720631634e05f8461d6e6866b23471559d` |
| 应用镜像 | `renice-scheduler-server:dev-0.0.2` |
| 镜像 ID | `sha256:f43e8caaac986011da5b2731c7532d5570b502ea854eb45583e4bace9918b7f8` |
| Kubernetes | Docker Desktop，client `v1.34.1`，server `v1.34.3` |
| 节点 | 单节点 `desktop-control-plane`，Debian 12 / WSL2，containerd 2.2.0 |
| 副本数 | Scheduler 3，Worker 3 |
| HTTP 目标 | `https://httpbingo.org/delay/8` |
| 任务参数 | timeout 30 秒，max attempts 2，retry backoff 1 秒 |

这是单节点开发集群上的 smoke test。HTTP 目标属于第三方服务，只用于验证状态路径，
不能作为稳定的性能基准或生产 SLA 证据。

### 6.2 成功结果

本次 execution 为 `86aec17b-f422-440d-8a1c-023c3b0ef43d`：

| 项目 | 实测值 |
| --- | --- |
| 被删除 Worker | `renice-scheduler-worker-8479ff8446-vwvld` |
| 重试 Worker | `renice-scheduler-worker-8479ff8446-q8fps` |
| attempt 1 | `running -> timeout`，fencing token `8` |
| attempt 2 | `scheduled -> running -> success`，fencing token `9` |
| kill 到 recovery | 30.711 秒 |
| recovery 到 attempt 2 running | 4.004 秒 |
| kill 到 execution success | 43.237 秒 |
| execution 最终状态 | `success` |
| 幂等重放 | 返回原 execution，`created=false` |

关键时间线：

| 时间（UTC） | 事件 |
| --- | --- |
| `05:22:10.261` | 强制删除 attempt 1 所在 Worker Pod |
| `05:22:40.974654` | `attempt_execution_timeout` 与 `execution_retry_scheduled` |
| `05:22:44.978927` | attempt 2 进入 `running` |
| `05:22:53.500645` | `execution_finished: running -> success` |

脚本的四项断言全部通过：attempt 1 超时、attempt 2 成功、fencing token 递增、
相同 `Idempotency-Key` 没有创建第二条 execution。完整证据位于：

```text
tmp/fault-worker-recovery/20260731T052206Z-1/
```

这里还有一个值得解释的结果：`retry_backoff_seconds=1`，但 recovery 到重新运行实测
为 4.004 秒。原因是 backoff 只决定 execution 最早何时可派发，而当前 dispatch loop
固定每 5 秒扫描一次；本次 execution 等待下一个扫描 tick 又消耗了约 3 秒。因此
“重试退避”和“实际重新派发延迟”不是同一个指标。

### 6.3 一次失败尝试

第一次使用 `https://httpbin.org/delay/8` 和 20 秒 timeout。attempt 1 被回收并成功创建
attempt 2，说明 recovery 链路已经工作；但第三方接口第二次响应超过 20 秒，attempt 2
返回 `context deadline exceeded`，最终 execution 为 `timeout`，脚本按预期以非零状态
退出。失败 execution 为 `ce692647-e18d-4492-9ffd-2e7b332f1dd4`，证据位于：

```text
tmp/fault-worker-recovery/20260731T051751Z-1/
```

这次失败说明故障实验也依赖测试目标的稳定性。它不能被删除或包装成系统恢复失败，
而应保留为“外部依赖耗尽重试预算”的负向样例。

### 6.4 结论与边界

本次实测证明了单个 Worker Pod 崩溃后，Scheduler 能基于 deadline 回收旧 attempt、
创建带新 fencing token 的 attempt，并最终完成 execution；同时验证了手动触发接口的
幂等去重。它尚未覆盖：

1. 伪造旧 Worker 的迟到 Result，直接验证 stale fencing token 被拒绝。
2. 节点宕机、网络分区或 Scheduler Leader 切换与 Worker 崩溃同时发生。
3. 多轮重复实验的 P50/P95/P99 恢复时间。

脚本用本机记录的删除时间与集群数据库事件时间计算耗时，因此节点与本机需要正常进行
时钟同步；这些数值适合作为恢复观测，不是纳秒级基准测试。
