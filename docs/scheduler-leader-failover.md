# Scheduler Leader Pod 故障切换实验

本文定义一个可重复的故障实验，用来验证当前 Scheduler Leader Pod 被强制删除后，
etcd 是否能让另一个 Scheduler 接任，以及新 Leader 是否能继续恢复和派发 PostgreSQL
中尚未完成的 execution。

脚本位于：

```text
scripts/fault/scheduler-leader-failover.sh
```

## 1. 实验验证什么

预期控制面路径为：

```text
old Leader elected
  -> attempt 1 running
  -> old Leader Pod deleted
  -> etcd lease expires
  -> another Scheduler becomes Leader
  -> attempt 1 deadline expires and is recovered
  -> attempt 2 is dispatched and succeeds
```

预期任务状态路径为：

```text
execution: pending -> scheduled -> running -> pending -> scheduled -> running -> success
attempt 1: scheduled -> running -> timeout
attempt 2: scheduled -> running -> success
```

脚本同时验证：

1. etcd 选举值从旧 Scheduler Pod 名切换为不同的 Pod 名。
2. attempt 1 的 `attempt_started` 事件由旧 Leader 写入。
3. `attempt_execution_timeout`、`execution_retry_scheduled` 以及 attempt 2 的创建和
   启动事件由新 Leader 写入。
4. attempt 2 的 fencing token 大于 attempt 1。
5. 使用相同 `Idempotency-Key` 重放触发请求时返回原 execution，且
   `created=false`。

这比“删除 Pod 后 Deployment 又补了一个 Pod”更强：Pod 重建只证明 Kubernetes 的
副本控制器工作，不能证明 Scheduler 已重新选主，也不能证明新 Leader 接管了数据库中
的未完成任务。这里使用 etcd election 记录和 PostgreSQL 审计事件共同证明接管链路。

本实验验证的是 fail-stop 后的重新选主和 `at-least-once` 恢复，不证明 exactly-once，
也不证明网络分区时不存在短暂重叠。fencing token 和下游幂等仍然是限制旧执行者副作用
的必要机制。

## 2. 实例身份如何产生

Scheduler Deployment 通过 Kubernetes Downward API 把 Pod 名注入 `POD_NAME`：

```yaml
env:
  - name: POD_NAME
    valueFrom:
      fieldRef:
        fieldPath: metadata.name
```

Scheduler 使用这个值参与 etcd `Campaign`，并把它写入 Scheduler 发起的 execution
event 的 `actor_id`。因此选举记录和数据库事件可以使用同一个实例 ID 关联。

修改代码后必须重新构建并部署 Scheduler 镜像。旧镜像仍会把选举值写成固定的
`scheduler`，脚本会拒绝删除无法对应到具体 Pod 的 Leader。

## 3. 前置条件

- Kubernetes 中至少运行两个 Ready Scheduler 和一个 Ready Worker。
- 任一 Ready etcd Pod 中包含 `etcdctl`；脚本会自动发现一个可用 Pod，也可以通过
  `ETCD_POD` 显式指定。
- 本机能够使用 `kubectl`，并已安装 Bash、`curl`、`jq` 和 GNU `date`。
- 当前 Kubernetes 身份可以读取和删除 `renice-scheduler` namespace 中的 Pod。
- 已配置 `ADMIN_API_KEY`。
- 准备一个由自己控制的公网慢 HTTP GET 地址。响应时间需要长到足以在 attempt 1
  运行期间删除 Leader，同时应短于 `TASK_TIMEOUT_SECONDS`。

Worker 的 HTTP executor 会拒绝 localhost、内网地址和云元数据地址。不要为实验关闭
SSRF 防护。第三方 delay 服务只适合临时 smoke test，不应作为稳定的性能或简历证据。

当前基础部署已经使用三成员 etcd，但本实验只验证 Scheduler 应用副本之间的 Leader
切换，不把 etcd member 故障容忍混在同一轮实验中。etcd 自身 HA 由独立的
[`etcd-member-failover`](etcd-member-failover.md) 实验验证。

## 4. 运行实验

脚本默认自动选择一个非 Leader Scheduler Pod，并把其控制 API 转发到本机 `18080`。
这样删除 Leader 不会同时切断脚本查询 execution 的 HTTP 连接。

```bash
export ADMIN_API_KEY='replace-with-the-cluster-secret'
export TARGET_URL='https://your-controlled-domain.example/delay?seconds=10'
export CONFIRM_SCHEDULER_DELETE=yes

bash scripts/fault/scheduler-leader-failover.sh
```

如果 API 已通过 Ingress 暴露，可以跳过脚本内置 port-forward：

```bash
export API_BASE_URL='https://scheduler.example.com'
export ADMIN_API_KEY='replace-with-the-cluster-secret'
export TARGET_URL='https://your-controlled-domain.example/delay?seconds=10'
export CONFIRM_SCHEDULER_DELETE=yes

bash scripts/fault/scheduler-leader-failover.sh
```

可调整参数：

| 环境变量 | 默认值 | 含义 |
| --- | ---: | --- |
| `NAMESPACE` | `renice-scheduler` | Kubernetes namespace |
| `LOCAL_PORT` | `18080` | 自动 port-forward 使用的本机端口 |
| `CONFIRM_SCHEDULER_DELETE` | 无 | 必须设为 `yes` 才允许删除 Leader Pod |
| `TASK_TIMEOUT_SECONDS` | `20` | 每个 HTTP attempt 的执行 deadline |
| `RETRY_BACKOFF_SECONDS` | `1` | attempt 超时后的重试退避 |
| `WAIT_TIMEOUT_SECONDS` | `180` | 每个等待阶段的最大秒数 |
| `POLL_INTERVAL_SECONDS` | `1` | 选举和 execution 查询间隔 |
| `API_QUERY_TIMEOUT_SECONDS` | `5` | 单次 API、etcdctl 与 Pod 请求超时 |
| `ETCD_POD` | 自动发现 | 执行 `etcdctl` 的 Pod |
| `ELECTION_PREFIX` | `/election/scheduler/` | Scheduler election key 前缀 |
| `OUTPUT_ROOT` | `tmp/fault-scheduler-failover` | 本地原始证据目录 |

## 5. 脚本的保护与断言

删除前，脚本会：

1. 检查 Scheduler 和 Worker 的 Ready 数量。
2. 创建 `max_attempts=2` 的慢 HTTP task，并等待 attempt 1 进入 `running`。
3. 读取 etcd election prefix，按最小 `create_revision` 定位当前 Leader。
4. 核对选举值确实是带正确 label 的 Scheduler Pod，并保存 Pod UID。
5. 验证 attempt 1 的 `attempt_started.actor_id` 等于该 Leader。
6. 再次读取 election 与 Pod UID，并再次确认 attempt 1 仍为 `running`。

只有这些检查全部通过，脚本才会执行：

```bash
kubectl delete pod --grace-period=0 --force --wait=false ...
```

删除后，任何断言失败、命令错误或中断信号都会尽力写入最后一份 execution 和 election
快照，并生成 `outcome=failed` 的 `summary.json`。

脚本不要求 attempt 2 使用不同 Worker。Scheduler Pod 崩溃后，同一个 Worker 可以重新
连接并再次被新 Leader 选中；本实验关注的是调度控制权和持久化审计者发生切换。

## 6. 证据与阅读方式

每次运行会在 `tmp/fault-scheduler-failover/<run-id>/` 生成：

| 文件 | 内容 |
| --- | --- |
| `task.json` | 本次创建的 task |
| `execution-created.json` | 初始 execution |
| `execution-before-failover.json` | 第一次观察到 attempt 1 running 的快照 |
| `execution-before-delete.json` | 删除 Leader 前二次确认的 execution |
| `election-before.json` | 首次确认的 Leader 和候选列表 |
| `election-confirmed-before-delete.json` | 删除前二次确认的 election |
| `election-after.json` | 新 Leader 产生后的 election |
| `execution-final.json` | 恢复后的 attempts 与事件时间线 |
| `execution-replay.json` | 相同幂等键的重放结果 |
| `summary.json` | Leader、Pod UID、时间点、恢复耗时与断言摘要 |

重点检查：

```text
old_leader.id != new_leader.id
fencing_token.attempt_2 > fencing_token.attempt_1
assertions 中八项均为 true
```

再检查 `execution-final.json`：恢复事件及 attempt 2 的 Scheduler 事件
`actor_id` 应等于 `new_leader.id`，attempt 1 的 `attempt_started.actor_id` 应等于
`old_leader.id`。

`leader_delete_to_new_leader_observed` 是脚本轮询到新 Leader 的时间，不是 etcd 内部的
精确选举耗时，会包含最多一个 `POLL_INTERVAL_SECONDS` 的观测误差。任务总恢复时间还
会受到 attempt deadline、recovery loop、dispatch loop 和下游响应耗时影响，不能把它
等同于单纯的 Leader election latency。

## 7. 实测记录

### 7.1 实验环境

| 项目 | 实测值 |
| --- | --- |
| 实验时间 | 2026-07-31 08:28:21 - 08:29:15 UTC |
| 源码状态 | 基于 HEAD `1bcef6865968b477c4f317b11324157dbcffd20e` 的当前未提交工作区构建 |
| 应用镜像 | `renice-scheduler-server:dev-0.0.3` |
| 镜像 digest | `sha256:444ad13a74a2eb608ab035297fa748539e61ccab51af7a8c1f9f0b1ca11e0428` |
| Kubernetes | Docker Desktop 单节点，client `v1.34.1`，server `v1.34.3` |
| 节点环境 | `desktop-control-plane`，Debian 12 / WSL2，containerd `2.2.0` |
| 数据组件 | PostgreSQL 3/3 Ready，etcd 单 Pod |
| 应用副本 | Scheduler 3，Worker 3 |
| HTTP 目标 | `https://httpbingo.org/delay/8` |
| 任务参数 | timeout 30 秒，max attempts 2，retry backoff 1 秒 |

### 7.2 结果

| 项目 | 实测值 |
| --- | --- |
| execution ID | `23de3d27-fb6c-4c04-ab2d-36a68a0b65a7` |
| 旧 Leader | `renice-scheduler-scheduler-65bd6b4cc9-bkb8q` |
| 新 Leader | `renice-scheduler-scheduler-65bd6b4cc9-jdlnw` |
| 删除到观测到新 Leader | 1.210 秒 |
| attempt 1 | `running -> timeout`，fencing token `11` |
| attempt 2 | `scheduled -> running -> success`，fencing token `12` |
| 删除到 attempt 1 recovery | 24.314 秒 |
| recovery 到 attempt 2 running | 6.006 秒 |
| 删除到 execution success | 38.521 秒 |
| Worker | 两个 attempt 均由 `renice-scheduler-worker-7b7d67955c-9lzx7` 执行 |
| 幂等重放 | 返回原 execution，`created=false` |
| 实验后副本 | Scheduler 3/3 Ready，replacement Pod 使用相同镜像 digest |

关键时间线：

| 时间（UTC） | 事件 |
| --- | --- |
| `08:28:24.894` | 旧 Leader 将 attempt 1 标记为 `running` |
| `08:28:31.143` | 强制删除旧 Leader Pod |
| `08:28:32.417` | 脚本观测到新 Leader |
| `08:28:55.521` | 新 Leader 写入 timeout 和 retry scheduled 事件 |
| `08:29:01.527` | 新 Leader 将 attempt 2 标记为 `running` |
| `08:29:09.728` | attempt 2 完成，execution 进入 `success` |

审计事件中的 `actor_id` 与 etcd election 记录一致：attempt 1 的创建与启动由旧 Leader
写入；attempt 1 timeout、execution retry、attempt 2 创建与启动均由新 Leader 写入。
脚本八项断言全部通过。

attempt 2 仍由 attempt 1 的 Worker 执行并不是异常。被删除的是 Scheduler Leader，
Worker 本身仍然存活；新 Leader 重新建立 Worker 连接后，可以再次选择同一个 IDLE
Worker。本实验要求控制权和 fencing token 发生变化，不要求 Worker ID 变化。

### 7.3 一次脚本预检失败

第一次完整运行在删除 Leader 之前被安全检查拦截。Git Bash 的 MSYS 参数转换把
`/election/scheduler/` 改写成 Windows 路径，导致 `etcdctl` 返回 0 个候选；旧版
`leader_from_snapshot` 又把空值送入 Base64 解码，最终得到乱码 Leader ID。

此次尝试已经创建 execution `fd17fb95-a2f0-4104-9c14-21e269da497b`，但没有删除任何
Pod。脚本随后增加 `MSYS_NO_PATHCONV=1`，并让空候选直接返回错误。修复后先用只读
`etcdctl` 验证能获取 3 个候选，再执行本节记录的成功实验。这次负向样例证明了删除前
的 Pod label 校验确实阻止了不可靠的故障注入。

### 7.4 结论与边界

本次实测证明：当前 Leader Pod 被强制删除后，另一个 Scheduler 能通过 etcd election
取得控制权，并根据 PostgreSQL 中的 deadline 回收旧 attempt、创建更大 fencing token
的新 attempt，最终完成 execution；审计事件可以准确区分故障前后的 Scheduler 实例，
幂等重放也没有创建第二条 execution。

它尚未证明：

1. 多节点 Kubernetes 中的物理节点宕机恢复；当前实验只有一个 Docker Desktop 节点。
2. 网络分区下旧 Leader 和新 Leader 是否存在短暂重叠，以及外部副作用是否重复。
3. etcd 成员故障容忍；这次历史实测发生在三成员升级前，当时 etcd 仍是单 Pod。
4. 稳定性能分布；本次只运行一轮，且使用第三方 HTTP delay 服务，不能据此声明
   P50/P95/P99 或生产 SLA。

完整原始证据位于：

```text
tmp/fault-scheduler-failover/20260731T082821Z-1724/
```
