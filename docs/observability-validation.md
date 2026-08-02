# Prometheus 与 Grafana 运行态验收

本文定义可重复的运行态验收，用真实任务和一次受控 Worker 缩容证明：Prometheus 能发现并
抓取 Scheduler/Worker，业务指标会随执行结果变化，Grafana provisioning 使用的 PromQL
有真实时序数据，而不只是 YAML 能被解析。

验收脚本位于：

```text
scripts/observability/verify-metrics.sh
```

## 1. 验收路径

```text
Scheduler/Worker Pod Ready
  -> Prometheus 中 Scheduler/Worker 的 up 指标全部为 1
  -> Active Leader = 1
  -> success / failed / timeout 三条 execution 完成
  -> 对应 worker outcome Counter 分别增长
  -> Worker Deployment 3 -> 2 -> 3
  -> Leader Scheduler 观测到 registered_workers 3 -> 2 -> 3
  -> Worker targets 恢复为 3 个 UP
  -> 查询整个实验窗口的 Leader 时序，预期采样点完整且全部等于 1
```

脚本对四类 outcome Counter 采用“单次查询记录完整基线 -> 触发 execution -> 等待终态
-> 等待下一次 Prometheus scrape -> 断言目标 Counter 精确增加 `1`，其他 Counter 不变”的
方式。这样既不会因为历史数据已有值而假通过，也能发现验收窗口内的额外任务流量。

Counter 没有 `execution_id` label，这是为了避免高基数。脚本无法从指标本身证明某次增长只由
指定 execution 产生，因此执行前必须停止 cron、手动触发等其他任务流量，并显式设置
`CONFIRM_ISOLATED_TASK_TRAFFIC=yes`。

## 2. 为什么使用缩容，而不是直接删除随机 Pod

直接删除一个 Worker Pod 后，Deployment 可能在下一个 Prometheus `15s` scrape 前就创建
并连接替代 Pod，时序里不一定能稳定看到 `3 -> 2 -> 3`。

脚本把 Worker Deployment 临时缩为 2 个副本，等 Kubernetes Ready Pod、Prometheus target
和 Leader 的 `registered_workers` 都观测到 2，再恢复为 3。缩容本身会由 Deployment
删除一个 Worker Pod，但故障窗口是确定的。必须显式设置 `CONFIRM_WORKER_SCALE=yes`。

成功、普通失败、`SIGINT`、`SIGTERM` 和未预期命令失败都会进入 `trap` 清理：

- 停止脚本创建的 API/Prometheus port-forward；
- 删除 port-forward 日志和原子写入临时文件；
- 若实验在缩容阶段中断，尽力把 Worker Deployment 恢复到原副本数；
- 在基础证据工具可用且 run 目录已建立后，失败会返回非零退出码并写入 `summary.json`；即使
  成功摘要已经生成，后续信号或命令失败也会将其覆盖为失败，不会把半完成实验标成通过。

## 3. 前置条件

1. `deploy/overlays/dev` 已部署，migration 已完成。
2. Scheduler、Worker、Prometheus 和 Grafana 均 Ready。
3. Worker Deployment 初始为 3 副本；Scheduler 默认为 3 副本。
4. 当前 Kubernetes 身份可以读取 Pod、读取 Deployment，并更新
   `deployments/scale`。
5. 准备三个由自己控制、且能通过 Worker SSRF 校验的公网 URL：
   - `SUCCESS_TARGET_URL`：返回 `2xx`；
   - `FAILED_TARGET_URL`：返回非 `2xx`，建议固定返回 `404`；
   - `TIMEOUT_TARGET_URL`：响应时间必须大于 `TIMEOUT_TASK_SECONDS`。
6. 本机安装 `curl`、`jq`、`kubectl`、GNU 工具和 Bash。
7. 验收期间停止 cron、手动触发和其他会执行任务的流量。

不要把 token 放进目标 URL 的 query。Task 详情会作为本地实验材料写到被 `.gitignore` 忽略的
`tmp/observability-validation/`。

## 4. 执行

Linux 或 Git Bash：

```bash
export ADMIN_API_KEY='replace-with-admin-api-key'
export SUCCESS_TARGET_URL='https://your-endpoint.example/status/204'
export FAILED_TARGET_URL='https://your-endpoint.example/status/404'
export TIMEOUT_TARGET_URL='https://your-endpoint.example/delay/5'
export CONFIRM_WORKER_SCALE=yes
export CONFIRM_ISOLATED_TASK_TRAFFIC=yes

bash scripts/observability/verify-metrics.sh
```

当前 Windows 主机必须显式使用 Git Bash，不能执行裸 `bash`：

```powershell
$env:ADMIN_API_KEY = 'replace-with-admin-api-key'
$env:SUCCESS_TARGET_URL = 'https://your-endpoint.example/status/204'
$env:FAILED_TARGET_URL = 'https://your-endpoint.example/status/404'
$env:TIMEOUT_TARGET_URL = 'https://your-endpoint.example/delay/5'
$env:CONFIRM_WORKER_SCALE = 'yes'
$env:CONFIRM_ISOLATED_TASK_TRAFFIC = 'yes'

& 'D:\git\bin\bash.exe' -lc '
  export PATH="/d/git/usr/bin:/d/git/mingw64/bin:/d/Anaconda3/Library/mingw-w64/bin:$PATH"
  cd /f/Personal/renice-scheduler
  scripts/observability/verify-metrics.sh
'
```

常用参数：

| 变量 | 默认值 | 作用 |
| --- | --- | --- |
| `NAMESPACE` | `renice-scheduler` | 目标 Namespace |
| `EXPECTED_SCHEDULERS` | `3` | 预期 Scheduler Pod/target 数 |
| `EXPECTED_WORKERS` | `3` | 初始及恢复后的 Worker 数 |
| `NORMAL_TASK_TIMEOUT_SECONDS` | `15` | success/failed 任务 timeout |
| `TIMEOUT_TASK_SECONDS` | `2` | timeout 场景的任务 timeout |
| `WAIT_TIMEOUT_SECONDS` | `180` | 每个等待阶段的最长时间 |
| `POLL_INTERVAL_SECONDS` | `2` | 脚本轮询间隔 |
| `QUERY_TIMEOUT_SECONDS` | `5` | 单次 Kubernetes/API/Prometheus 查询超时 |
| `RANGE_STEP_SECONDS` | `5` | Leader range query 的采样步长，用于计算预期样本数 |
| `API_BASE_URL` | 空 | 已有控制 API 地址；为空则自动 port-forward |
| `PROMETHEUS_BASE_URL` | 空 | 已有 Prometheus 地址；为空则自动 port-forward |
| `CONFIRM_WORKER_SCALE` | 空 | 确认允许临时缩容 Worker Deployment，必须为 `yes` |
| `CONFIRM_ISOLATED_TASK_TRAFFIC` | 空 | 确认验收期间没有其他任务流量，必须为 `yes` |
| `OUTPUT_ROOT` | `tmp/observability-validation` | 证据根目录 |

## 5. 关键 PromQL

Scheduler/Worker 抓取目标的即时健康状态：

```promql
up{job=~"renice-scheduler-(scheduler|worker)"}
```

`up` 是 Prometheus 每次抓取后自动生成的指标。值为 `1` 表示该 target 最近一次抓取成功，
值为 `0` 表示抓取失败。脚本同时断言 Scheduler/Worker 返回的时序数量等于预期 Pod 数，
避免只有部分 target 成功时假通过。

所有活跃 Leader 数：

```promql
sum(renice_scheduler_leader) or vector(0)
```

`or vector(0)` 会把没有 Leader 时的空向量显式转换成 `0`。脚本还会根据
`start`、`end` 和 `step` 计算预期样本数；缺失任何采样点都会失败，不能让 `[1, 缺失, 1]`
假装成 Leader 始终为 `1`。

只读取 Leader Scheduler 观察到的 Worker 连接数，避免 follower 上的 `0` 干扰：

```promql
max(
  renice_scheduler_registered_workers
  * on(namespace, pod)
  renice_scheduler_leader
) or vector(0)
```

一次读取四类任务结果累计值，避免四次请求跨越不同 scrape 时刻：

```promql
sum by (outcome) (renice_worker_tasks_total)
```

Prometheus 尚未出现的 outcome 不会返回时序；脚本会把缺失的
`completed`、`failed`、`timeout`、`cancelled` 初始化为 `0`，再比较完整快照。

Grafana 中看一段时间内的执行速率：

```promql
sum by (outcome) (
  rate(renice_worker_tasks_total[$__rate_interval])
)
```

## 6. 证据文件

每次执行创建一个独立目录：

```text
tmp/observability-validation/<UTC timestamp>-<pid>/
```

重点文件：

| 文件 | 内容 |
| --- | --- |
| `summary.json` | 总体结果、八项断言、三类 outcome 增量和 Worker 转换 |
| `targets-before.json` | 初始 Scheduler/Worker 的 `up` 即时向量 |
| `targets-worker-down.json` | Worker 缩为 2 个时的 `up` 即时向量 |
| `targets-restored.json` | Worker 恢复为 3 个后的 `up` 即时向量 |
| `leader-observations.ndjson` | 各关键阶段 Active Leader 点观测 |
| `leader-range.json` | 整个实验窗口的 Active Leader range query 原始结果 |
| `*-scenario.json` | 单个 outcome 的 execution ID、Counter 基线、终值和增量 |
| `*-execution-final.json` | execution 终态、attempt 和 event 证据 |
| `worker-transition.json` | `registered_workers` 的 `3 -> 2 -> 3` 证据 |

验收成功必须同时满足：脚本退出码为 `0`，且：

```bash
jq -e '
  .outcome == "passed"
  and ([.assertions[]] | all)
' tmp/observability-validation/<run-id>/summary.json
```

断言失败、`SIGINT` 或 `SIGTERM` 都应返回非零退出码。只要基础证据工具可用且 run 目录已
建立，失败摘要就会记录 `failed_phase` 和 `failure_reason`；若缩容已经发生，还会记录恢复
副本数是否成功。若最基础的 `jq`、`date`、`mkdir`、`mv` 或 `rm` 本身缺失，只能通过
stderr 和非零退出码报告，因为此时无法可靠创建 JSON 证据。

## 7. Grafana 截图

运行脚本成功后，打开 provisioned 的 `Renice Scheduler Overview` Dashboard，选择包含本次
`started_at` 至 `completed_at` 的时间范围，再保存一张脱敏截图到：

```text
docs/images/observability/grafana-overview.png
```

截图至少应同时展示：

- `Active leaders = 1`；
- Worker 连接数的 `3 -> 2 -> 3`；
- `completed`、`failed`、`timeout` 三条 outcome 时序。

截图前检查 URL、API key、Pod UID、主机名和个人目录没有出现在画面中。没有成功的
`summary.json` 时，不使用仅由 Dashboard JSON 渲染出来的空面板充当运行态证据。

![Grafana 运行态验收](images/observability/grafana-overview.png)

## 8. 本轮验证状态

2026-08-01 已在重新启动的本地 Kubernetes 集群完成真实运行态验收：

| 项目 | 验证值 |
| --- | --- |
| Kubernetes client/server | `v1.36.1` / `v1.36.1` |
| Scheduler/Worker 镜像 | `renice-scheduler-server:dev-0.0.4` |
| 运行镜像 ID | `sha256:66c63433038cce6bf7387e7f9d4d342b13122e3167c6ca7893a5eb027d647145` |
| Prometheus / Grafana | `v3.5.0` / `12.1.0` |
| 验收 run id | `20260801T162215Z-3422` |
| 验收窗口 | `2026-08-01T16:22:15Z` 至 `2026-08-01T16:26:06Z` |
| 证据目录 | `tmp/observability-validation/20260801T162215Z-3422/` |

运行结果：

- 3 个 Scheduler 与 3 个 Worker 的 `up` 均为 `1`；
- success、failed、timeout execution 均到达预期终态，对应 Counter 各增长 `1`；
- Worker Deployment 与 Leader 侧 `registered_workers` 均观测到 `3 -> 2 -> 3`；
- Active Leader 的 8 次关键点观测和 39 个 range 样本全部为 `1`，预期样本数与实际样本数一致；
- `summary.json` 的 8 项最终断言全部为 `true`，脚本退出码为 `0`；
- 普通失败、`SIGINT`、`SIGTERM` smoke 的退出码分别为 `1`、`130`、`143`，失败摘要均通过
  JSON 断言；
- Grafana provisioning 更新后无需 UI 配置即可展示同一验收窗口，脱敏截图已保存到
  `docs/images/observability/grafana-overview.png`。

修复后的脚本已通过 Bash 语法检查，以及 Counter 精确增量、其他 outcome 污染、Counter 回退、
Leader 缺采样点/非 `1` 值、preflight 失败摘要和成功摘要覆盖的非集群 smoke test。本轮又在隔离
其他任务流量后执行了完整运行态复验，最终 run 由修复后的原脚本直接产生，没有依赖临时 wrapper。

早期脚本直接读取 `/api/v1/targets`。在 Docker Desktop 的 port-forward 链路中，该接口偶发
出现“完整响应体已经收到，但连接未正常结束”的现象。最终改为查询 Prometheus 自动生成的
`up` 即时向量：它直接表达最近一次抓取是否成功，响应更小，也能保留 `job`、`pod`、
`namespace` 和 `instance` 证据标签。

当前 Windows Docker Desktop 环境还会在 Prometheus JSON 已按 `Content-Length` 完整接收后，偶发让
`curl` 等待连接关闭并以 `28` 退出。脚本只在响应能够解析为 Prometheus `status=success` envelope
时接纳该退出码，随后仍严格校验 `resultType`、时序数量、标签和值；空响应、截断 JSON、HTTP 错误
或其他 `curl` 错误仍会让验收失败。

这些证据只能证明本次环境中的 Pod 发现、抓取、指标增长和受控缩容恢复；它不能证明生产
SLA、告警可达性、长期指标保留或跨节点高可用，也不能在并发任务环境中把 Counter 增量与
某个 execution 建立严格的一对一因果关系。脚本通过隔离任务流量、execution 终态，以及
目标 Counter 精确 `+1` 且其他 Counter 不变来建立可复现的关联证据。
