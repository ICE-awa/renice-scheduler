# renice-scheduler

一个使用 Go 实现的分布式定时任务调度器。PostgreSQL 保存任务事实，etcd 负责
Scheduler Leader 选举和 Worker 注册，Scheduler 通过 gRPC 双向流派发 HTTP 任务。

当前核心版本支持：

- 一次性计划与标准五字段 Cron，支持 IANA 时区；
- 多 Scheduler 竞选，只有 Leader 执行物化、恢复与派发；
- Worker 心跳、ACK、执行超时、失败分类和结果回传；
- at-least-once、幂等键、attempt、退避重试与 fencing token；
- CloudNativePG 一主多副本、三成员 etcd 和可重复故障实验；
- Prometheus 指标与开箱即用的 Grafana provisioning。

## 系统架构

```mermaid
flowchart LR
    Client["API Client"] -->|"HTTP + Bearer Token"| API["Service: renice-scheduler-api"]
    API -->|"load balance"| Schedulers["Scheduler Pods x3\n每个副本均提供控制 API"]

    Schedulers <-->|"tasks / schedules / executions\nattempts / events"| PG["CloudNativePG x3"]
    Schedulers <-->|"election / watch / lease"| ETCD["etcd x3"]
    ETCD -->|"选出 1 个任期 Leader"| Leader["Leader Scheduler\n1 of 3"]
    Leader -. "角色属于其中一个 Pod" .-> Schedulers

    Workers["Worker Pods x3"] -->|"lease registration"| ETCD
    Leader <-->|"gRPC bidi stream"| Workers
    Workers -->|"HTTP task"| Target["Public HTTP Target"]

    Prometheus["Prometheus"] -->|"scrape /metrics"| Schedulers
    Prometheus -->|"scrape /metrics"| Workers
    Grafana["Grafana"] -->|"PromQL"| Prometheus
```

PostgreSQL 是任务状态与审计事件的事实来源；etcd 不保存完整任务历史，只承担控制面选举、
租约和发现。

## Scheduler 架构

```mermaid
flowchart TD
    Start["Start Scheduler"] --> Session["创建 etcd Session\nTTL 5 秒"]
    Session --> Campaign["Campaign 阻塞等待 Leader 任期"]
    Campaign -->|"等待期间 Session 过期"| Session
    Campaign -->|"Elected"| Term["创建 leaderCtx"]

    Term --> Watch["Watch Worker registry"]
    Term --> Schedule["Schedule loop"]
    Term --> Recovery["Recovery loop"]
    Term --> Dispatch["Dispatch loop"]

    Schedule --> Claim["FOR UPDATE SKIP LOCKED\n领取到期 schedule"]
    Claim --> Materialize["同一事务创建 execution\n并推进 next_run_at"]

    Dispatch --> Reserve["选择并预留 IDLE Worker"]
    Reserve --> Attempt["创建 attempt + fencing token"]
    Attempt --> Assignment["发送 TaskAssignment"]
    Assignment -->|"Accepted ACK"| Running["MarkExecutionRunning"]
    Running --> Result["持久化 Result 与审计事件"]

    Recovery --> Expired["扫描 ACK / execution deadline"]
    Expired --> Retry["终结旧 attempt\n或设置 next_dispatch_at"]
    Retry --> Dispatch

    Term -->|"Session lease lost"| LeaseLost["取消 leaderCtx"]
    Term -->|"SIGTERM / shutdown"| Shutdown["取消进程 context"]
    LeaseLost --> Clean["停止循环、关闭 Worker stream、清理任期状态"]
    Shutdown --> Clean
    Clean -->|"lease lost"| Session
    Clean -->|"shutdown"| Exit["退出进程"]
```

旧 Leader 观察到租约丢失后会取消当前任期的 goroutine；数据库条件更新和 fencing token
继续阻止过期 attempt 写入新状态。

## Worker 架构

```mermaid
flowchart TD
    subgraph WorkerPod["Worker Pod"]
        Start["Start Worker"] --> Register["使用 etcd Lease 注册\nPod IP:9000"]
        Start --> GRPC["监听 WorkerService.Connect"]
        Stream["gRPC 双向流"] --> Heartbeat["每 2 秒上报 IDLE / BUSY\n及当前 execution"]
        Stream --> Receive["接收 TaskAssignment"]
    end

    Register --> ETCD["etcd /workers registry"]
    ETCD -->|"Watch"| Leader["Leader Scheduler"]
    Leader -->|"Dial Pod IP:9000"| GRPC
    GRPC --> Stream

    Receive --> Validate["校验 ID、deadline、fencing token 和状态"]
    Validate -->|"非法或 BUSY"| Reject["Rejected ACK"]
    Validate -->|"可执行"| Accept["Accepted ACK"]
    Accept --> Deadline["创建带 deadline 的 execution context"]
    Deadline --> Executor["HTTP Executor"]
    Executor --> Safety["SSRF 校验 / 禁止重定向\n响应体上限 / 稳定 Idempotency-Key"]
    Safety --> Classify["completed / failed / timeout / cancelled\nretryable / permanent"]
    Classify --> Result["回传 TaskResult + fencing token"]
    Result --> Stream

    Stream -->|"断连或取消"| Close["取消执行并释放连接状态"]
```

单个 Worker 同时只接受一个 assignment；执行状态由同一条 stream 的发送循环串行回传，
避免并发 `Send` 和 BUSY 状态竞争。

## 调度与一致性

一次计划触发对应一个 `execution_id`，每次重试对应新的 attempt。Scheduler 在 PostgreSQL
事务中写入 execution、attempt 和 execution event，并用以下机制控制重复和旧写入：

| 机制 | 作用 |
| --- | --- |
| `Idempotency-Key` | 手动触发重放时返回原 execution |
| `schedule_id + scheduled_at` 唯一约束 | 防止同一次计划被重复物化 |
| attempt + deadline | 记录 ACK、运行、超时和重试过程 |
| fencing token | 拒绝旧 Leader 或旧 attempt 的迟到结果 |
| `FOR UPDATE SKIP LOCKED` | 多个 materializer 并发领取时避免阻塞和重复领取 |

## 性能基线

2026-07-31 在本地 PostgreSQL 环境物化 50,000 条到期 schedule：

| Materializer | 吞吐量 | P50 | P95 | P99 | 重复 fire |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 364.26 executions/s | 2.6842 ms | 3.7993 ms | 4.6018 ms | 0 |
| 2 | 622.17 executions/s | 3.1344 ms | 4.3986 ms | 5.2347 ms | 0 |
| 4 | 1,266.86 executions/s | 3.0971 ms | 4.2073 ms | 4.9589 ms | 0 |

9 组测试均满足 execution 数与 schedule 数一致、重复 fire 为 0、剩余到期任务为 0。
完整环境、测试矩阵和 `EXPLAIN ANALYZE` 见
[调度物化性能基线](docs/schedule-benchmark.md)。

## 故障实验

| 故障 | 关键结果 | 完整记录 |
| --- | --- | --- |
| Worker Pod 被删除 | attempt 1 超时，attempt 2 使用更大 fencing token 成功；总恢复至 success 43.237 s | [Worker 恢复](docs/worker-failure-recovery.md) |
| Scheduler Leader 被删除 | 1.210 s 观测到新 Leader，新 Leader 回收旧 attempt 并完成重试 | [Leader 切换](docs/scheduler-leader-failover.md) |
| etcd Raft Leader 被删除 | 两个 survivor 保持线性一致读写；35.640 s 观测到新 Leader，最终恢复 3/3 | [etcd 成员切换](docs/etcd-member-failover.md) |
| PostgreSQL Primary 被删除 | 20.391 s 观测到 `-rw` 切换，故障前数据可读、故障后 execution 可写 | [PostgreSQL 切换](docs/postgres-primary-failover.md) |

以上均为 Docker Desktop 单节点集群中的单次脚本轮询观测值，包含 Kubernetes 调度与取证开销，
不代表生产 SLA。

## 可观测性

Scheduler 暴露 Leader、Worker 注册、派发和恢复指标；Worker 暴露连接状态、任务结果与执行时长。
Prometheus 自动发现 Pod，Grafana datasource 和 Dashboard 由 ConfigMap 自动 provision。

一次完整运行态验收中：

- 3 个 Scheduler 与 3 个 Worker target 全部 `UP`；
- `completed`、`failed`、`timeout` Counter 分别精确增加 1，其他 outcome 未变化；
- Leader 侧注册 Worker 数完整观测到 `3 -> 2 -> 3`；
- Active Leader 的 39/39 个 range 样本全部等于 1。

![Grafana 运行态验收](docs/images/observability/grafana-overview.png)

复现步骤和证据结构见
[Prometheus 与 Grafana 运行态验收](docs/observability-validation.md)。

## Kubernetes 部署

发布清单使用 Kustomize + Argo CD。执行下面的命令前，需要有可用的 Kubernetes 集群和
`kubectl`，并已通过 tag workflow 发布 `v0.0.1` tag 与同名 GHCR 镜像。真实
`deploy/base/secret.yaml` 不提交到 Git，需要先从示例创建：

```bash
kubectl create namespace argocd --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -n argocd --server-side --force-conflicts -f \
  https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml

kubectl apply -f deploy/base/namespace.yaml
cp deploy/base/secret.example.yaml deploy/base/secret.yaml
# 将两个 change_me 替换为随机值
kubectl apply -f deploy/base/secret.yaml

kubectl apply --server-side -f \
  https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.30/releases/cnpg-1.30.0.yaml
kubectl rollout status deployment/cnpg-controller-manager -n cnpg-system --timeout=300s

kubectl apply -f deploy/argocd/application-release.yaml
```

Argo CD 同步顺序：

```text
Namespace -> ConfigMap -> etcd / PostgreSQL -> migration -> Scheduler / Worker / observability
```

Migration 使用 `Sync` Hook 和 sync wave。迁移失败会阻止业务 Deployment 进入后续 wave；
成功后 Job 自动清理。发布 Application 固定跟踪 Git tag `v0.0.1`，工作负载使用
`ghcr.io/ice-awa/renice-scheduler-server:v0.0.1`。

查看同步与运行状态：

```bash
kubectl get applications -n argocd renice-scheduler
kubectl get pods -n renice-scheduler
kubectl logs -n renice-scheduler -l app=renice-scheduler-scheduler --tail=100
```

本地访问控制 API 和 Grafana：

```bash
kubectl port-forward -n renice-scheduler service/renice-scheduler-api 8080:8080
kubectl port-forward -n renice-scheduler service/renice-scheduler-grafana 3000:3000
```

## 发布镜像

推送符合 `vMAJOR.MINOR.PATCH`（可带预发布后缀）的 Git tag 后，GitHub Actions 会验证
Go 测试与构建，并自动发布：

```text
ghcr.io/ice-awa/renice-scheduler-server:<git-tag>
ghcr.io/ice-awa/renice-scheduler-server:latest
```

例如：

```bash
git tag -a v0.0.1 -m "release: v0.0.1"
git push origin v0.0.1
```
