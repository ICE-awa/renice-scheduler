# renice-scheduler

此项目为个人简历练手项目，基于 etcd，go，nextjs，PostgreSQL，Redis 实现分布式的定时任务调度器。

## 部署步骤

此项目仅支持使用 Kubernetes 进行部署，需要有 CloudNativePG。可选择使用 Argo CD 作为 GitOps 部署方式

部署命令：
```bash
# 1. 安装 CloudNativePG Operator
kubectl apply --server-side -f https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.30/releases/cnpg-1.30.0.yaml
kubectl rollout status deployment/cnpg-controller-manager -n cnpg-system --timeout=300s

# 2. 创建业务 Namespace 和 PostgreSQL Cluster
kubectl apply -f deploy/base/namespace.yaml
kubectl apply -f deploy/base/configmap.yaml
# 控制 API Key 不提交到 Git。请替换下面的示例值。
kubectl create secret generic renice-scheduler-admin \
  -n renice-scheduler \
  --from-literal=ADMIN_API_KEY='replace-with-a-random-secret'
kubectl apply -f deploy/base/postgres.yaml
kubectl wait --for=condition=Ready cluster/renice-scheduler-postgres -n renice-scheduler --timeout=300s

# 3. 执行数据库 migration
kubectl delete job renice-scheduler-migrate -n renice-scheduler --ignore-not-found
kubectl apply -f deploy/jobs/migrate.yaml
kubectl wait --for=condition=complete job/renice-scheduler-migrate -n renice-scheduler --timeout=300s
kubectl logs -n renice-scheduler job/renice-scheduler-migrate

# 4. migration 成功后才能启动 Scheduler 和 Worker
kubectl apply -k deploy/overlays/dev
kubectl rollout status deployment/renice-scheduler-scheduler -n renice-scheduler
kubectl rollout status deployment/renice-scheduler-worker -n renice-scheduler
```

`deploy/base/secret.example.yaml` 只说明 Secret 的字段结构，不在
`kustomization.yaml` 中自动部署，也不应写入真实密钥。

当前基础部署使用三成员 etcd。若集群曾运行仓库旧版的单成员 etcd，不能只把
StatefulSet 的 `replicas` 改成 3；旧 PVC 中的单成员 Raft 配置与新集群不兼容。
一次性重建步骤见
[`docs/etcd-member-failover.md`](docs/etcd-member-failover.md#3-从旧单成员集群升级)。

## 最小控制 API

控制 API 运行在 Scheduler Pod 的 `8080` 端口。每个 Scheduler 副本都能处理
API 请求，但只有 etcd 选出的 Leader 会执行调度循环。开发环境可先转发端口：

```bash
kubectl port-forward -n renice-scheduler service/renice-scheduler-api 8080:8080
export ADMIN_API_KEY='replace-with-a-random-secret'
```

创建一个 HTTP 任务：

```bash
curl -X POST http://127.0.0.1:8080/api/v1/tasks \
  -H "Authorization: Bearer ${ADMIN_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "example health check",
    "task_type": "http",
    "payload": {
      "url": "https://example.com/",
      "method": "GET"
    },
    "timeout_seconds": 30,
    "max_attempts": 3,
    "retry_backoff_seconds": 5
  }'
```

为任务创建一次性计划。`run_at` 使用 RFC3339 时间，并且必须晚于当前时间：

```bash
curl -X POST http://127.0.0.1:8080/api/v1/tasks/<task_id>/schedules \
  -H "Authorization: Bearer ${ADMIN_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{
    "schedule_type": "once",
    "run_at": "2026-07-30T16:00:00+08:00"
  }'
```

到达 `run_at` 后，当前 Leader 会从 PostgreSQL 原子领取该计划并生成一条
`pending` execution。一次性计划随后被关闭；Scheduler 重启或并发扫描不会为
同一个 `schedule_id + scheduled_at` 重复生成 execution。

为任务创建周期计划。当前只接受标准五字段 Cron，`timezone` 使用 IANA 时区名；
省略时默认为 `Asia/Shanghai`：

```bash
curl -X POST http://127.0.0.1:8080/api/v1/tasks/<task_id>/schedules \
  -H "Authorization: Bearer ${ADMIN_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{
    "schedule_type": "cron",
    "cron_expression": "*/5 * * * *",
    "timezone": "Asia/Shanghai"
  }'
```

每次触发后，Leader 会在创建 `pending` execution 的同一事务中推进
`next_run_at`。当前停机补偿采用 coalesce 策略：如果 Scheduler 停机期间错过多次
触发，恢复后只为最早的未处理 fire 创建一条 execution，再从恢复时刻计算下一次
未来触发，避免瞬间灌入大量补偿任务。

使用响应中的 `id`（即 `task_id`）手动触发一次执行。相同的
`Idempotency-Key` 重复请求
会返回同一条 execution，而不会重复创建：

```bash
curl -X POST http://127.0.0.1:8080/api/v1/tasks/<task_id>/executions \
  -H "Authorization: Bearer ${ADMIN_API_KEY}" \
  -H 'Idempotency-Key: manual-demo-001'
```

使用触发响应中的 `id`（即 `execution_id`）查询 execution、attempt 和审计事件时间线：

```bash
curl http://127.0.0.1:8080/api/v1/executions/<execution_id> \
  -H "Authorization: Bearer ${ADMIN_API_KEY}"
```

## Worker 故障恢复实验

仓库提供了一个可重复的故障注入脚本：它会在 attempt 运行期间强制删除对应的
Worker Pod，并验证 deadline recovery、重试 attempt、fencing token 递增和手动触发
幂等性。该脚本具有破坏性，只能在开发或专用实验集群运行。

实验前置条件、命令、断言和证据文件说明见
[`docs/worker-failure-recovery.md`](docs/worker-failure-recovery.md)。

## Scheduler Leader 故障切换实验

Scheduler 使用 Kubernetes Pod 名作为 etcd election value 和数据库 execution event 的
`actor_id`。仓库提供了 Leader failover 脚本：它会定位并强制删除当前 Leader Pod，
等待另一个 Scheduler 接任，然后验证新 Leader 完成 attempt recovery、重新派发、
fencing token 递增和幂等重放。

该脚本具有破坏性，只能在开发或专用实验集群运行。前置条件、命令、安全检查、证据
文件、实测记录与实验边界见
[`docs/scheduler-leader-failover.md`](docs/scheduler-leader-failover.md)。

## etcd 成员故障切换实验

基础部署包含三个持有独立 PVC 的 etcd member。仓库提供 Raft Leader 故障注入脚本：
它会定位并删除真实的 etcd Leader Pod，在 replacement 暂缓创建期间验证两个 survivor
仍能形成 quorum、完成 KV 写入，并确认 Scheduler election 与 Worker registry 可读；
随后验证同名 Pod 复用原 PVC/member ID 回归，最后完成一条真实 HTTP execution。

该脚本具有破坏性，只能在开发或专用实验集群运行。集群结构、单成员升级步骤、运行
命令、证据文件和实验边界见
[`docs/etcd-member-failover.md`](docs/etcd-member-failover.md)。

2026-07-31 在 Docker Desktop 单节点集群完成一次实测：删除真实 Raft Leader 后，
脚本在 `6832 ms` 观测到新 Leader，在 `19668 ms` 观测到三成员全部恢复；两成员窗口
内线性一致 KV 写读成功，原 PVC/member ID 回归，恢复后的 HTTP execution 成功。
这些是脚本轮询观测值，不代表多节点生产 SLA。

如需使用 Argo CD 部署，则需要先创建 namespace 并下载 ArgoCD
```bash
kubectl create namespace argocd --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -n argocd --server-side --force-conflicts -f https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml
```
