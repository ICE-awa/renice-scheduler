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

如需使用 Argo CD 部署，则需要先创建 namespace 并下载 ArgoCD
```bash
kubectl create namespace argocd --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -n argocd --server-side --force-conflicts -f https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml
```