# 三成员 etcd Leader 故障切换实验

本文说明如何把开发集群中的单成员 etcd 升级为三成员集群，并通过可重复的故障注入证明：

1. 三个 Pod 对应三个不同的 etcd member ID。
2. 当前 Raft Leader 停止后，剩余两个成员仍满足多数派并选出新 Leader。
3. 降级期间仍可完成一次线性一致的 KV 写入与读取。
4. Scheduler election 和 Worker registry 仍可从 etcd 读取。
5. replacement Pod 复用原 PVC 和 member ID，集群最终恢复为 3/3 healthy。
6. 恢复后仍能创建并完成一条真实 HTTP execution。

实验脚本位于：

```text
scripts/fault/etcd-member-failover.sh
```

## 1. 先区分两种 Leader

本项目里同时存在两种 Leader，它们不是一回事：

| Leader | 谁选举 | 负责什么 |
| --- | --- | --- |
| etcd Raft Leader | 三个 etcd member | 复制并提交 etcd 自身的 KV 日志 |
| Scheduler Leader | 多个 Scheduler 通过 etcd `Campaign` | 扫描、恢复和派发 PostgreSQL 中的任务 |

删除 etcd Raft Leader 后，目标是证明 **etcd 本身仍有 quorum**。Scheduler Leader 可能保持不变，也可能因为短暂断连重新竞选；脚本只要求恢复后 election 中仍有唯一可观察的 Scheduler Leader。

三成员集群最多容忍一个成员不可用：

```text
3 members -> quorum = floor(3 / 2) + 1 = 2
```

只剩两个健康成员时仍可提交写入；同时失去两个成员时只剩一个，不再具有多数派，写入必须失败。这不是 bug，而是 Raft 为避免脑裂所要求的安全边界。

## 2. Kubernetes 部署结构

[`deploy/base/etcd.yaml`](../deploy/base/etcd.yaml) 包含四类资源：

1. `renice-scheduler-etcd`：普通 ClusterIP Service，供 Scheduler 和 Worker 使用 `2379`。
2. `renice-scheduler-etcd-peer`：Headless Service，为每个 member 提供稳定 DNS。
3. `renice-scheduler-etcd` StatefulSet：三个有固定 ordinal 和独立 PVC 的 member。
4. PodDisruptionBudget：对 voluntary eviction 保持至少两个可用 member。

当前清单固定使用 `quay.io/coreos/etcd:v3.6.12`，并通过 multi-arch manifest digest
锁定镜像内容；它与 Go 的 `client/v3 v3.6.12` 保持同一版本。Scheduler 和 Worker
启用了 `RejectOldCluster`，连接低于 client 支持窗口的 etcd 时会直接启动失败，避免
版本漂移被延迟到运行期才暴露。

三个稳定身份为：

```text
renice-scheduler-etcd-0.renice-scheduler-etcd-peer
renice-scheduler-etcd-1.renice-scheduler-etcd-peer
renice-scheduler-etcd-2.renice-scheduler-etcd-peer
```

StatefulSet 使用 `podManagementPolicy: Parallel`。原因是静态三成员集群至少需要两个成员同时启动才能形成 quorum；默认 `OrderedReady` 会等待 `-0` Ready 后才创建 `-1`，而 `-0` 单独无法通过健康检查，最终形成启动死锁。

PodDisruptionBudget 只限制 drain、eviction 等自愿中断，不能阻止管理员直接执行 `kubectl delete pod`。故障脚本正是故意绕过 PDB 来验证真实的进程丢失路径。

## 3. 从旧 etcd 集群升级

### 3.1 为什么不能直接把 replicas 改成 3

旧 PVC 中持久化的 Raft 成员表只有一个 member。直接扩容时：

- `etcd-0` 会从旧数据目录恢复单成员集群。
- `etcd-1` 和 `etcd-2` 会按新配置尝试创建三成员集群。
- 两边 cluster ID 和成员表不一致，无法组成同一个 quorum。

另外，StatefulSet 的 `serviceName` 和 `podManagementPolicy` 不能原地修改。因此从仓库旧版单成员配置升级时，需要进行一次开发环境重建。

如果开发集群已经运行过旧清单中的三成员 `v3.4.13`，同样不要直接让 `v3.6.12`
读取旧 PVC。etcd 只支持逐个 minor 的滚动升级；本项目的 etcd 只保存可重建的
election 和 Worker lease，因此开发环境仍使用下一节的停应用、删除 etcd PVC、重建
集群流程。需要保留业务数据的生产集群必须按 `3.4 -> 3.5 -> 3.6` 逐级升级，不能使用
这里的删除 PVC 方案。

### 3.2 一次性重建命令

下面的操作会删除 etcd 的旧 PVC。etcd 中的 Scheduler election 和 Worker lease 会丢失，但它们会在应用重启后重新注册；PostgreSQL 中的 task、schedule、execution 和 event 不受影响。

不要在保存其他重要 etcd key 的共享集群执行这些命令。

```bash
# 先停掉持续使用 etcd 的应用，避免重建期间产生无意义的重试日志。
kubectl scale deployment/renice-scheduler-scheduler \
  deployment/renice-scheduler-worker \
  -n renice-scheduler --replicas=0

# 删除旧 StatefulSet。默认策略会保留 PVC，所以再明确删除旧数据卷。
kubectl delete statefulset renice-scheduler-etcd \
  -n renice-scheduler --wait=true

kubectl delete pvc -n renice-scheduler \
  etcd-data-renice-scheduler-etcd-0 \
  etcd-data-renice-scheduler-etcd-1 \
  etcd-data-renice-scheduler-etcd-2 \
  --ignore-not-found

# 创建 Headless Service、三成员 StatefulSet 和 PDB。
kubectl apply -f deploy/base/etcd.yaml
kubectl rollout status statefulset/renice-scheduler-etcd \
  -n renice-scheduler --timeout=300s

# 恢复应用副本；它们会重新 Campaign 和注册 Worker lease。
kubectl scale deployment/renice-scheduler-scheduler \
  deployment/renice-scheduler-worker \
  -n renice-scheduler --replicas=3

kubectl rollout status deployment/renice-scheduler-scheduler \
  -n renice-scheduler --timeout=300s
kubectl rollout status deployment/renice-scheduler-worker \
  -n renice-scheduler --timeout=300s
```

全新 namespace 不存在旧 StatefulSet/PVC，不需要执行重建步骤，直接按 README 的部署流程即可。

### 3.3 2026-07-31 一次性重建记录

本次在 Docker Desktop 单节点 Kubernetes 集群完成了旧单成员数据的重建。执行窗口为
2026-07-31 10:42:29 - 10:48:35 UTC（北京时间 18:42:29 - 18:48:35）。

升级前基线：

| 项目 | 实际状态 |
| --- | --- |
| Kubernetes context | `docker-desktop`，单节点 `desktop-control-plane` |
| etcd StatefulSet | `1/1`，`OrderedReady`，`serviceName=renice-scheduler-etcd` |
| 旧 etcd member | `renice-scheduler-etcd-0` / `66e9582706dd42c1` |
| 旧 etcd cluster ID | `11854773509163036043` |
| 应用副本 | Scheduler `3/3`，Worker `3/3` |
| PostgreSQL | CloudNativePG `3/3`，三个 PostgreSQL PVC 均保留 |

实际执行顺序：

1. 把 Scheduler 和 Worker 都缩容到 0，确认两个 Deployment 已达到 `0/0`。
2. 删除旧 `renice-scheduler-etcd` StatefulSet，等待旧 `etcd-0` Pod 完全退出。
3. 只删除 `etcd-data-renice-scheduler-etcd-*` PVC，没有删除 PostgreSQL PVC。
4. 应用本文件第 3.2 节对应的三成员配置。
5. 等待 etcd StatefulSet 达到 `3/3 Ready`，验证成员表与一次 KV 写读删。
6. 把 Scheduler 和 Worker 恢复到 3 个副本，验证 election、registry 和 HTTP 健康检查。

新的 StatefulSet 于 10:43:25 UTC 创建，三个 member 在本次观测中约 8 秒达到
`3/3 Ready`，且重启次数均为 0：

| Pod | member ID | Raft 角色 | PVC UID |
| --- | --- | --- | --- |
| `renice-scheduler-etcd-0` | `16d503f195f8897b` | Leader | `3228c6b5-ad95-4547-b13c-845ad2f3547e` |
| `renice-scheduler-etcd-1` | `3d35ddbda92c32d7` | Follower | `b26f8d9b-cad0-4d95-9879-8a5947fcd8ce` |
| `renice-scheduler-etcd-2` | `5319826273615f63` | Follower | `42e2b3c9-0459-4b1a-a7f4-4a6c61db3255` |

三个 endpoint 报告相同的新 cluster ID `17987244207624650189`、三个不同的
member ID，并且只有 `etcd-0` 的 `IS LEADER` 为 `true`。PDB 状态为
`currentHealthy=3`、`desiredHealthy=2`、`disruptionsAllowed=1`。

本次还执行了一个最小一致性检查：

```text
etcd-0: PUT /verification/three-member-rebuild ok-20260731
etcd-1: GET /verification/three-member-rebuild -> ok-20260731
etcd-2: DEL /verification/three-member-rebuild -> 1
```

恢复应用后观测到：

- Scheduler Deployment `3/3`，etcd election prefix 中有 3 个 candidate；
- 只有 `renice-scheduler-scheduler-65bd6b4cc9-wt7rn` 记录 `elected as leader`，
  另外两个副本保持 follower；
- Worker Deployment `3/3`，`/workers/` 下有 3 个 lease，并持续向 Leader 发送心跳；
- 控制 API `/livez` 和 `/readyz` 均返回 `{"status":"ok"}`。

这次重建证明旧单成员数据已经被替换，三成员静态集群可以形成 quorum，应用也能在
临时 election/lease 数据丢失后重新注册。它还没有证明删除 Raft Leader 后的故障切换；
该结论必须以第 5 节脚本生成的 `before.json`、`after.json`、`recovered.json` 和
`summary.json` 为准。另外，三个 member 都运行在同一物理节点上，因此不代表节点级
高可用。

## 4. 运行前检查

确认三个 Pod 均为 Ready：

```bash
kubectl get pods -n renice-scheduler \
  -l app=renice-scheduler-etcd -o wide
```

查看成员表和 Raft Leader：

```bash
kubectl exec -n renice-scheduler renice-scheduler-etcd-0 -- \
  /usr/local/bin/etcdctl \
  --endpoints=http://renice-scheduler-etcd-0.renice-scheduler-etcd-peer:2379,http://renice-scheduler-etcd-1.renice-scheduler-etcd-peer:2379,http://renice-scheduler-etcd-2.renice-scheduler-etcd-peer:2379 \
  endpoint status --cluster --write-out=table
```

预期看到三个不同的 member ID、同一个 cluster ID，并且只有一行 `IS LEADER=true`。

运行脚本的 Kubernetes 身份至少需要：

- get/list/delete/patch Pod；
- get StatefulSet 和 PVC；
- exec 到 etcd Pod；
- 在未设置 `API_BASE_URL` 时读取 Service 并执行 port-forward。

必须准备一个由自己控制、Worker 安全策略允许访问的公网 HTTP/HTTPS URL。不要为了实验关闭 SSRF 防护。

## 5. 执行实验

```bash
export ADMIN_API_KEY='replace-with-the-cluster-secret'
export TARGET_URL='https://your-controlled-domain.example/health'
export CONFIRM_ETCD_LEADER_DELETE=yes

bash scripts/fault/etcd-member-failover.sh
```

控制 API 已通过 Ingress 暴露时，可以跳过脚本内的 port-forward：

```bash
export API_BASE_URL='https://scheduler.example.com'
```

常用参数：

| 环境变量 | 默认值 | 含义 |
| --- | ---: | --- |
| `NAMESPACE` | `renice-scheduler` | Kubernetes namespace |
| `LOCAL_PORT` | `18080` | 自动 port-forward 使用的本地端口 |
| `WAIT_TIMEOUT_SECONDS` | `180` | 每个恢复阶段的最大等待时间 |
| `POLL_INTERVAL_SECONDS` | `1` | 状态轮询间隔 |
| `API_QUERY_TIMEOUT_SECONDS` | `5` | 单次 kubectl、etcdctl 和 HTTP 查询超时 |
| `TASK_TIMEOUT_SECONDS` | `30` | 恢复后业务验证任务的超时 |
| `OUTPUT_ROOT` | `tmp/fault-etcd-member-failover` | 本地原始证据目录 |

## 6. 脚本如何避免“假成功”

脚本按以下顺序执行：

```text
3/3 healthy
  -> 从 endpoint status 找到真实 Raft Leader
  -> 保存 before.json
  -> 给 Leader Pod 添加临时 finalizer
  -> 再次确认 Leader 未变化
  -> 删除 Leader Pod，暂缓同名 replacement 创建
  -> 确认旧容器已终止，且旧 endpoint 从 survivor 内不可达
  -> 只查询两个 survivor endpoint
  -> 验证新 Raft Leader、Scheduler election、Worker registry
  -> 在两成员 quorum 上执行临时 KV put/get
  -> 移除 finalizer
  -> replacement Pod 使用原 PVC 恢复
  -> 验证原 member ID 回归且 3/3 healthy
  -> 创建并完成一条 HTTP execution
```

临时 finalizer 的目的不是生产设计，而是让实验有一个明确的“两成员窗口”。如果直接删除 StatefulSet Pod，replacement 通常很快创建，脚本可能还没采集降级状态，集群就已经回到三个进程。

无论脚本成功、失败还是收到 SIGINT/SIGTERM，cleanup 都会尽力只移除自己添加的 finalizer，避免 Pod 永久停在 `Terminating`。若机器在 cleanup 前断电，可手动移除：

```bash
kubectl patch pod -n renice-scheduler <terminating-etcd-pod> \
  --type=json \
  -p='[{"op":"remove","path":"/metadata/finalizers/0"}]'
```

执行手动命令前必须先查看 `.metadata.finalizers`，确认对应位置确实是
`fault.renice.cc/hold-etcd-replacement`，不要误删其他 controller 的 finalizer。

## 7. 证据文件

每次运行会写入：

```text
tmp/fault-etcd-member-failover/<run-id>/
```

| 文件 | 内容 |
| --- | --- |
| `before.json` | 故障前 3 个 endpoint、member、Raft Leader、Scheduler election 和 Worker registry |
| `confirmed-before-delete.json` | 删除前二次确认快照 |
| `after.json` | 仅两个 survivor 可达时的新 Leader 和临时 KV 验证 |
| `recovered.json` | 3/3 恢复、replacement UID、PVC UID 和 member ID |
| `task.json` | 恢复后创建的业务验证任务 |
| `execution-created.json` | 手动触发结果 |
| `execution-final.json` | 最终 `success` execution、attempt 和 event 时间线 |
| `summary.json` | 关键身份、耗时和断言摘要；失败时记录失败阶段 |

通过标准：

```text
summary.outcome == "passed"
old_raft_leader.member_id != new_raft_leader.member_id
after.raft.reachable_endpoint_count == 2
after.degraded_check.old_leader_process_stopped == true
after.degraded_check.old_leader_endpoint_unreachable == true
recovered.raft.reachable_endpoint_count == 3
summary.assertions 中十项均为 true
execution-final.status == "success"
```

## 8. 实验边界

本实验可以证明的是：在当前 Kubernetes 环境中，一个 etcd member Pod/进程停止后，两个 survivor 能维持 quorum，replacement 能从原 PVC 回归，应用控制面最终恢复可用。

它不能证明：

1. 两个 etcd member 同时故障时仍可写；三成员集群本来就不具备这个能力。
2. 网络分区中的少数派行为、磁盘损坏、快照恢复或数据中心灾难恢复。
3. TLS、客户端认证、静态加密、备份和定期 restore 演练。
4. 单节点 Docker Desktop 上的物理节点高可用。三个 Pod 仍共享同一台宿主机和控制面。
5. 一次实测可以代表稳定的 P50/P95/P99 或生产 SLA。

## 9. 实测记录

第 3.3 节记录了早期三成员重建与启动验证。本节分别保留 `v3.6.12` 最新复测和
`v3.4.13` 历史运行，所有数字均来自脚本生成的原始证据，没有使用人工估算值。

### 9.1 etcd v3.6.12 最新复测

本次证据位于：

```text
tmp/fault-etcd-member-failover/20260731T145958Z-5286/
```

| 项目 | 实测值 |
| --- | --- |
| 实验时间 | 2026-07-31 15:00:58 - 15:02:27 UTC（北京时间 23:00:58 - 23:02:27） |
| 源码状态 | 基于 HEAD `5de9202` 的当前未提交工作区，包含 `v3.6.12` 清单、client 防护和故障脚本修复 |
| Kubernetes 环境 | Docker Desktop 单节点；client `v1.34.1`，server `v1.34.3` |
| etcd 镜像 | `quay.io/coreos/etcd:v3.6.12`，digest `sha256:702d7b4881c6da8e66ae010cb9fb11b20076d4842da63fa2259425e5a351f5b6` |
| etcd cluster ID | `17987244207624650189` |
| 旧 Raft Leader | `renice-scheduler-etcd-2` / `5319826273615f63` |
| 新 Raft Leader | `renice-scheduler-etcd-1` / `3d35ddbda92c32d7` |
| 删除到脚本观测到新 Leader | `35640 ms` |
| 删除到脚本观测到 3/3 healthy | `71153 ms` |
| 两成员窗口 | 旧 Leader 进程已终止、旧 endpoint 不可达，两个 survivor 上的线性一致 KV put/get 成功 |
| Scheduler election / Worker registry | 故障前和两成员窗口均为 3 个 Scheduler candidate、3 个 Worker |
| replacement | Pod UID `c685ef29-ab7d-4fe6-bdc4-a66a8b832f5a -> 9984b011-5541-4b45-b96f-e13bb5c85662`；PVC UID `604a015a-780a-43b9-a2ec-f53bd32277b6` 与 member ID 保持不变 |
| 恢复后 execution | `e70aacad-0f3d-4dd1-8193-18e952491f78`，attempt 1 / fencing token 16 / HTTP 200 / `success` |
| 最终断言 | `summary.outcome=passed`，十项 assertion 全部为 `true` |

时间线：

```text
15:00:58.817Z  删除 etcd-2（旧 Raft Leader）
15:01:34.457Z  观测到 etcd-1 成为新 Leader
                旧进程已终止、旧 endpoint 不可达，临时 KV put/get 成功
15:01:39Z      解除临时 finalizer，允许 StatefulSet 创建 replacement
15:02:09.970Z  etcd-2 复用原 PVC/member ID 回归，3/3 endpoint healthy
15:02:20.267Z  恢复后的 HTTP execution 与 attempt 均为 success
15:02:27Z      脚本输出 outcome=passed
```

实验结束后再次核对：etcd、Scheduler、Worker 均为 `3/3 Ready`，三个 endpoint 都报告
`v3.6.12` 且只有一个 Leader；所有 etcd Pod 均无 finalizer 和 deletion timestamp，
`/fault/` 下没有残留临时 key。`35640 ms` 与 `71153 ms` 包含脚本轮询、Kubernetes
查询和快照采集开销，只能解释为本次脚本的观测上界，不能当作纯 Raft 选举延迟。

### 9.2 etcd v3.4.13 历史对照

以下数据来自：

```text
tmp/fault-etcd-member-failover/20260731T110645Z-3876/
```

该历史运行尚未把“旧 endpoint 不可达”作为独立断言，因此只有九项 assertion。保留
这组数据用于对照，不把它冒充为新版复测结果。

| 项目 | 实测值 |
| --- | --- |
| 实验时间 | 2026-07-31 11:06:45 - 11:07:30 UTC（北京时间 19:06:45 - 19:07:30） |
| 源码状态 | 基于 HEAD `627e785` 的当前未提交工作区，包含三成员配置与最终脚本修复 |
| Kubernetes 与节点环境 | Docker Desktop 单节点；client `v1.34.1`，server `v1.34.3`；Debian 12 / WSL2；containerd `2.2.0` |
| etcd 镜像 | `rancher/etcd:v3.4.13`，digest `sha256:1687da8d2743594b07dffe57d0675e8011695b3aa21f8c1637dc5ad1208d57b0` |
| etcd cluster ID | `17987244207624650189` |
| 旧 Raft Leader | `renice-scheduler-etcd-2` / `5319826273615f63` |
| 新 Raft Leader | `renice-scheduler-etcd-0` / `16d503f195f8897b` |
| 删除到观测到新 Leader | `6832 ms`（脚本轮询观测值） |
| 删除到 3/3 healthy | `19668 ms`（脚本轮询观测值） |
| 降级期间 KV put/get | 两个 survivor 上线性一致写入与读取成功 |
| Scheduler election / Worker registry | 故障前和两成员窗口均为 3 个 Scheduler candidate、3 个 Worker |
| replacement | Pod UID 改变，PVC UID `42e2b3c9-0459-4b1a-a7f4-4a6c61db3255` 与 member ID `5319826273615f63` 保持不变 |
| 恢复后 execution | `08f44b77-0ab8-4eb7-ae68-3bed5b23c15c`，attempt 1 / fencing token 15 / HTTP 200 / `success` |

### 9.3 v3.4.13 时间线与状态对账

```text
11:07:01.682Z  删除 etcd-2（旧 Raft Leader）
11:07:08.514Z  观测到 etcd-0 成为新 Leader，Raft term 4 -> 5
                仅 etcd-0、etcd-1 可达，临时 KV put/get 成功
11:07:09Z      解除临时 finalizer，允许 StatefulSet 创建 replacement
11:07:21.350Z  etcd-2 复用原 PVC/member ID 回归，3/3 endpoint healthy
11:07:22Z 后   创建真实 HTTP task 与 manual execution
11:07:30Z      execution success，脚本输出 outcome=passed
```

`before.json`、`after.json` 和 `recovered.json` 对账结果：

- 可达 endpoint 数量按 `3 -> 2 -> 3` 变化；
- 故障期间 member list 仍保留三个成员，但只有两个 endpoint 可达；
- Raft term 从 4 增加到 5，Leader member ID 确实发生变化；
- Scheduler election 和 Worker registry 在两成员 quorum 上仍可读取；
- replacement Pod UID 从 `ccf07a82-6c26-493a-90e0-b71c42137b39` 变为
  `80a1b879-4724-4e93-a7b4-53d0a02930fa`，证明这是新 Pod；
- PVC UID 和 member ID 均未变化，证明 replacement 复用了原数据目录和成员身份；
- 最终三个 endpoint 均健康，Pod 无残留 finalizer 或 deletion timestamp。

恢复后的业务验证使用 `http://example.com/` 作为 HTTP smoke test 目标。任务
`31abf333-5168-4cc6-bf92-2d630644bf61` 创建了 execution
`08f44b77-0ab8-4eb7-ae68-3bed5b23c15c`；Scheduler
`renice-scheduler-scheduler-65bd6b4cc9-wt7rn` 创建并派发 attempt，Worker
`renice-scheduler-worker-7b7d67955c-cwx9t` 返回 HTTP 200，最终 execution 与 attempt
都为 `success`。该第三方目标只用于功能 smoke test，不用于声明外部服务 SLA。

### 9.4 脚本迭代中发现的问题

首次正式运行前后的失败均发生在删除 Leader 之前，没有修改 etcd 集群：

1. 从 PowerShell 直接启动 Git Bash 时没有加载 `/usr/bin`，导致找不到 GNU `date`。
   最终运行使用 login shell，并保留脚本的依赖预检。
2. Windows 单进程命令行长度有限。旧实现把完整 Kubernetes Pod JSON 通过
   `jq --argjson` 传递，触发 `Argument list too long`。最终实现先把 Pod 响应裁剪为
   name、UID、deletion timestamp、phase 和 ready 五个字段，再生成快照。
3. 初版耗时使用删除命令后的第二次取时作为计算基准，并把毫秒写成 JSON string。
   最终实现直接从 `leader_delete_at` 计算 epoch，并以 JSON number 输出；因此
   `11:07:08.514 - 11:07:01.682 = 6832 ms` 可以严格对账。
4. etcd lease ID 是 `uint64`，经 JSON number 和 `jq` 可能丢失低位。lease ID 不参与
   本实验断言，最终证据只保留 candidate/worker 的 key、身份、地址和数量。
5. etcd `v3.6` 的 `endpoint status --write-out=simple` 在旧版列中间新增了
   `StorageVersion`、`DBSizeInUse`、`Quota` 等字段，按固定列序解析会把 DB size 误认为
   `is_leader`。当前脚本改为按 `--write-out=fields` 的字段名读取，再通过 endpoint Pod
   名与 member list 的精确十六进制 ID 建立映射，避免版本增加列时发生静默错位。

最新 `v3.6.12` 复测的十项 assertion 和历史 `v3.4.13` 运行的九项 assertion 均为
`true`，并已分别与对应三阶段快照和 `execution-final.json` 对账。结果证明的是当前
单节点 Kubernetes 环境中的 member 进程故障容忍和应用恢复，不等价于物理节点高可用，
也不能据单次运行声明 P50/P95/P99 或生产 SLA。

历史运行的完整原始证据位于：

```text
tmp/fault-etcd-member-failover/20260731T110645Z-3876/
```
