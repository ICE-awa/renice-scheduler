# CloudNativePG Primary Pod 故障切换实验

本文定义一个可重复的故障实验，用来验证 CloudNativePG 当前 Primary Pod 被强制删除后，
能否把写入口切换到新的 Primary，并让未重启的 Scheduler 恢复 PostgreSQL 读写、由未重启
的 Worker 继续完成任务。

脚本位于：

```text
scripts/fault/postgres-primary-failover.sh
```

## 1. 实验验证什么

实验路径为：

```text
CloudNativePG 3/3 healthy + synchronous Replica streaming
  -> 创建并完成 before execution
  -> 强制删除真实 Primary Pod
  -> 不同实例成为 Primary
  -> <cluster>-rw Service 指向新 Primary
  -> Scheduler /readyz 恢复
  -> 查询 before execution，确认原数据仍存在
  -> 创建并完成 after execution
  -> 原 Primary 同名 Pod 以新 UID 回归
  -> CloudNativePG 恢复 3/3 healthy 和同步复制
```

脚本断言：

1. 故障前 Cluster 为 `3/3 healthy`，且 `pg_stat_replication` 至少包含一个
   `streaming + sync/quorum` Replica。
2. Cluster 的 `status.currentPrimary`、Pod 的 `cnpg.io/instanceRole=primary` 标签和
   `<cluster>-rw` EndpointSlice 指向同一个 Pod/UID，避免误删 Replica。
3. 故障前一条真实 HTTP execution 已完成并落库。
4. 删除后由不同 Pod 成为 Primary，`rw` Service 也已切换到它。
5. Scheduler 和 Worker 的业务容器不重启，控制 API 的 `/readyz` 重新可用。
6. 故障前 execution 在切换后仍可查询，故障后还能创建并完成新 execution。
7. 原 Primary 的同名 Pod 以新 UID 回归，Cluster 恢复 `3/3 healthy` 和同步复制。
8. 故障前后的 Scheduler/Worker Pod 名、UID、业务容器 `restartCount` 与 `containerID`
   均相同，排除 Pod 未替换但容器进程已经重启的假成功。

这比“删除数据库 Pod 后又出现三个 Running Pod”更强。Pod 重建只能证明 Operator
补副本；上述业务证据还验证了写入口切换、已有数据可读和恢复后的新写入。

## 2. 为什么应用不用知道新 Primary 的 Pod 名

Scheduler 进程连接的是 CloudNativePG 管理的稳定 Service：

```text
renice-scheduler-postgres-rw:5432
```

而不是某个具体 Pod：

```text
renice-scheduler-postgres-2:5432
```

故障切换时，CloudNativePG 更新 `-rw` Service 的 EndpointSlice，使它指向新 Primary。
Scheduler 配置中的 hostname 不变。Worker 不直接连接 PostgreSQL；它在本实验中用于证明
故障恢复后的任务执行链仍然可用。

Scheduler 的 `pgxpool` 中已经连到旧 Primary 的 TCP connection 不会被“搬到”新
Primary。旧连接可能在切换窗口返回断连或读写错误；后续重新建立的 connection 会再次
解析/连接 `-rw` Service，并进入新 Primary。脚本同时比较 Scheduler 业务容器的
`restartCount` 与 `containerID`，因此通过时可以排除“Scheduler 已重启并创建了全新连接池”
这一解释。本实验仍不宣称请求零失败或零中断。

脚本故意不对创建 task、触发 execution 这类 POST 自动重试。请求超时时，可能出现
“数据库已经提交，但客户端没收到响应”的歧义；无脑重试会创建额外 task。业务写重试必须
先设计稳定幂等键和查询/对账路径，不能由故障脚本掩盖这个边界。

## 3. 前置条件

### 3.1 集群和配置

需要：

- 已安装 CloudNativePG Operator。
- `renice-scheduler-postgres` 有 3 个实例且处于 `Cluster in healthy state`。
- 当前仓库配置保持：

```yaml
postgresql:
  synchronous:
    method: any
    number: 1
    dataDurability: required
```

- Scheduler 和 Worker 均已部署、Ready，并已完成 migration。
- 当前 Kubernetes 身份能够读取 CNPG Cluster/EndpointSlice、执行 Pod 内的 `psql`，
  以及删除 PostgreSQL Pod。

### 3.2 HTTP 目标

准备一个由自己控制、Worker SSRF 策略允许访问的公网 HTTP/HTTPS URL。该 URL 应快速
返回 2xx；不要为实验关闭内网、localhost 或云元数据地址防护。

### 3.3 工具

脚本面向 Bash，需要：

```text
bash curl jq kubectl GNU date
```

Windows 可在 Git Bash 或 WSL 中运行。运行前确认 `kubectl` 指向专用开发集群。

## 4. 运行实验

脚本包含显式破坏确认。没有下面的 `yes` 就不会删除 Pod：

```bash
export ADMIN_API_KEY='replace-with-your-admin-api-key'
export TARGET_URL='https://your-controlled-endpoint.example/health'
export CONFIRM_POSTGRES_PRIMARY_DELETE=yes

bash scripts/fault/postgres-primary-failover.sh
```

常用环境变量：

| 变量 | 默认值 | 作用 |
| --- | --- | --- |
| `NAMESPACE` | `renice-scheduler` | 业务 Namespace |
| `POSTGRES_CLUSTER` | `renice-scheduler-postgres` | CloudNativePG Cluster 名 |
| `SCHEDULER_CONTAINER` | `scheduler` | Scheduler Pod 中需要保持进程身份的业务容器名 |
| `WORKER_CONTAINER` | `worker` | Worker Pod 中需要保持进程身份的业务容器名 |
| `ADMIN_API_KEY` | 无 | 控制 API Bearer token，必填 |
| `TARGET_URL` | 无 | 两条 HTTP 业务探针的目标，必填 |
| `CONFIRM_POSTGRES_PRIMARY_DELETE` | 无 | 必须显式设置为 `yes` |
| `API_BASE_URL` | 无 | 已有 API 地址；未设置时脚本自动 port-forward |
| `LOCAL_PORT` | `18080` | 自动 port-forward 使用的本机端口 |
| `TASK_TIMEOUT_SECONDS` | `30` | HTTP task timeout |
| `WAIT_TIMEOUT_SECONDS` | `300` | 每个恢复阶段的总等待上限 |
| `POLL_INTERVAL_SECONDS` | `1` | 状态轮询间隔 |
| `API_QUERY_TIMEOUT_SECONDS` | `5` | 单次 Kubernetes/API 查询超时 |
| `OUTPUT_ROOT` | `tmp/fault-postgres-primary-failover` | 本地证据根目录 |

不要在共享或生产集群运行。脚本使用 `--grace-period=0 --force` 模拟 Primary 进程突然
消失，会制造一个真实写不可用窗口。

## 5. 删除命令超时为什么不能直接判失败或成功

`kubectl delete` 超时有三种可能：

1. API Server 没收到删除请求，旧 UID 仍正常运行。
2. API Server 已接受删除，但客户端没收到响应。
3. 原 Pod 已删除，Operator 甚至已经创建了同名新 UID。

所以脚本会再次读取 Pod：

- Pod 不存在、已出现 `deletionTimestamp`，或同名 Pod 的 UID 已改变：继续观察恢复。
- 旧 UID 仍存在且没有删除时间：停止实验。
- Kubernetes API 也无法查询：状态未知，停止实验。

这避免了把网络超时错误地解释成“删除一定失败”，也避免在未知状态下再次删除别的实例。

## 6. 证据文件

每次运行创建独立目录：

```text
tmp/fault-postgres-primary-failover/<UTC timestamp>-<pid>/
```

主要文件：

| 文件 | 内容 |
| --- | --- |
| `before.json` | 故障前 CNPG 角色、`rw` endpoint、复制状态、应用 Pod/容器进程身份和业务 ID |
| `after.json` | 新 Primary 首次被一致识别时的 CNPG 与应用 Pod/容器进程快照 |
| `recovered.json` | 恢复 `3/3 healthy` 后的快照、同步复制和应用 Pod/容器进程身份 |
| `before-task.json` | 故障前创建的 task |
| `before-execution-created.json` | 故障前 trigger 响应 |
| `before-execution-final.json` | 故障前 execution 成功详情 |
| `before-execution-after-failover.json` | 切换后重新读取的同一 execution |
| `after-task.json` | 故障后创建的 task |
| `after-execution-created.json` | 故障后 trigger 响应 |
| `after-execution-final.json` | 故障后 execution 成功详情 |
| `summary.json` | 最终断言、Primary 身份和时间线；失败时记录失败阶段 |

重点查看：

```bash
jq . tmp/fault-postgres-primary-failover/<run-id>/summary.json
```

成功摘要中的三个时间值分别是：

- `delete_to_new_primary`：发出删除请求到脚本同时确认新 Primary 和 `rw` endpoint。
- `delete_to_readyz`：发出删除请求到控制 API 数据库 readiness 可用。
- `delete_to_three_of_three_healthy`：发出删除请求到旧实例补回、同步复制恢复。

它们都是按 `POLL_INTERVAL_SECONDS` 轮询得到的**观测上界**，包含 Kubernetes API、
Operator、Service endpoint、应用连接和脚本轮询延迟，不是纯 PostgreSQL promotion 耗时。

## 7. 实测记录

2026-08-01 在 Docker Desktop 单节点 Kubernetes `v1.34.3` 开发集群完成一次实测。
实验开始前 CloudNativePG 为 `3/3 healthy`，同步复制策略为
`dataDurability: required`；HTTP 业务探针使用 `https://example.com/`，因此目标站点
可用性属于实验外部变量。

故障注入与恢复结果：

| 观测项 | 结果 |
| --- | --- |
| 原 Primary | `renice-scheduler-postgres-1` |
| 新 Primary | `renice-scheduler-postgres-2` |
| 原 Primary 同名 Pod | 以新 UID 回归 |
| 删除到新 Primary 与 `-rw` endpoint 一致 | `20391 ms` |
| 删除到控制 API readiness 恢复 | `22065 ms` |
| 删除到集群恢复 `3/3 healthy` | `33043 ms` |
| 新 Primary 出现后的 readiness 失败轮询 | `0` 次 |

`summary.json` 中十项断言全部为 `true`：故障前 execution 成功；Primary 与 `-rw`
endpoint 完成切换；控制 API 恢复；故障前 execution 仍可读取；故障后能够创建并完成
新 execution；集群回到 `3/3 healthy`；原 Primary 同名 Pod 以新 UID 回归；同步 Replica
恢复；Scheduler/Worker 的 Pod UID、业务容器 `containerID` 与 `restartCount` 均未变化。

本次三个耗时都是 `1s` 轮询得到的观测上界。它们只能作为这次单节点开发环境实验的
证据，不能解释为生产环境 SLA，也不能单独代表 PostgreSQL promotion 的内部耗时。

## 8. 实验边界

- 本实验不宣称零中断。切换窗口内，旧 pgxpool connection 和正在执行的 SQL 可能失败。
- 脚本只检查名为 `scheduler` 和 `worker` 的业务容器；若部署中修改了容器名，需要通过
  `SCHEDULER_CONTAINER`、`WORKER_CONTAINER` 同步指定。
- `dataDurability: required` 配合同步 Replica 降低已确认事务丢失风险，但不能替代备份、
  PITR、跨节点/跨可用区演练和恢复演练。
- Docker Desktop 单节点 Kubernetes 只能证明 Pod/数据库进程故障后的恢复。三个数据库
  Pod 仍位于同一物理节点，无法证明机器宕机、磁盘损坏或机房故障下的 HA。
- 脚本验证故障前数据可读和故障后数据可写，不对故障窗口并发流量统计错误率，也不证明
  所有业务请求都无损。
- `TARGET_URL` 的可用性会影响业务探针。它属于实验外部依赖，正式记录时应说明目标和
  运行环境。
- 没有对应运行产出的 `summary.json` 时，不要把某次观测值复用为其他环境的切换耗时。
