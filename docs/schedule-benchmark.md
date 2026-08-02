# 调度物化性能基线

本文记录 PostgreSQL 到期 schedule 领取与 execution 物化的可复现实验。以下结果来自 2026-07-31 的一次完整实测；后续更换机器、Go 架构或资源限制后应重新运行，不能混用不同环境的数据。

## 1. 当前测量边界

当前实现每次调用 `MaterializeNextDueSchedule` 只领取一条到期 schedule，并在一个事务中完成：

1. 使用 `FOR UPDATE SKIP LOCKED` 领取一条到期 schedule。
2. 读取 task 快照。
3. 插入 execution 和 `execution_created` event。
4. 关闭 once schedule。
5. 提交事务。

总耗时只覆盖上述物化循环，不包含 PostgreSQL 容器启动、migration、造数、`ANALYZE` 和结果校验。P50/P95/P99 逐次采集成功的 `MaterializeNextDueSchedule` 调用耗时；最后用于确认队列已排空的 `ErrNoDueSchedule` 调用以及失败调用不会进入样本。测试固定使用 seed `20260731`，把到期时间分布在基准时刻之前 24 小时内。

这是一组数据库轮询基线，不代表 HTTP QPS，也不测 Worker 真正执行任务的耗时。

## 2. 测试矩阵

| 到期 schedule 数 | materializer 数 | 总耗时 | 吞吐量（executions/s） | 样本数 | P50 | P95 | P99 | execution 数 | 重复 fire 数 | 剩余到期数 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1 | 2.4728612 s | 404.39 | 1,000 | 2.4436 ms | 3.3437 ms | 4.0024 ms | 1,000 | 0 | 0 |
| 1,000 | 2 | 1.4023137 s | 713.11 | 1,000 | 2.6482 ms | 3.9609 ms | 5.6069 ms | 1,000 | 0 | 0 |
| 1,000 | 4 | 0.7729542 s | 1,293.74 | 1,000 | 2.9210 ms | 3.8065 ms | 4.2808 ms | 1,000 | 0 | 0 |
| 10,000 | 1 | 26.7032341 s | 374.49 | 10,000 | 2.5980 ms | 3.7480 ms | 4.5446 ms | 10,000 | 0 | 0 |
| 10,000 | 2 | 13.6536934 s | 732.40 | 10,000 | 2.6762 ms | 3.5899 ms | 4.2524 ms | 10,000 | 0 | 0 |
| 10,000 | 4 | 7.5595714 s | 1,322.83 | 10,000 | 2.8963 ms | 4.1214 ms | 5.0825 ms | 10,000 | 0 | 0 |
| 50,000 | 1 | 137.2656305 s | 364.26 | 50,000 | 2.6842 ms | 3.7993 ms | 4.6018 ms | 50,000 | 0 | 0 |
| 50,000 | 2 | 80.3639056 s | 622.17 | 50,000 | 3.1344 ms | 4.3986 ms | 5.2347 ms | 50,000 | 0 | 0 |
| 50,000 | 4 | 39.4675325 s | 1,266.86 | 50,000 | 3.0971 ms | 4.2073 ms | 4.9589 ms | 50,000 | 0 | 0 |

分位数使用 nearest-rank 方法计算，样本只包含成功完成的物化调用。每组样本数均等于对应的 schedule 数。

测试会自动断言：

- 成功返回的物化数等于造数规模。
- 每个 schedule 恰好对应一个 scheduled execution。
- 不存在重复的 `schedule_id + scheduled_at`。
- once schedule 全部关闭，且没有遗留到期记录。
- 每条 execution 都有一个 `execution_created` event。

## 3. 记录环境

每次填写结果前先记录环境，否则不同机器的数据无法比较。

| 项目 | 实际值 |
| --- | --- |
| 日期与 Git commit | 2026-07-31；`5a6445def87b1ca63fb13353ed7e6866154e4ae7`，工作区包含尚未提交的 Cron 与 benchmark 改动 |
| OS / CPU / 内存 | Windows 11 家庭版 `10.0.26200`；Intel Core i7-14700HX；28 逻辑 CPU；63.78 GiB 内存 |
| Go 版本 | `go1.26.2 windows/386` |
| Docker Engine / Docker Desktop 版本 | Client/Server `29.5.3`；Docker Desktop，WSL2 kernel `6.6.87.2-microsoft-standard-WSL2` |
| PostgreSQL 镜像 | `postgres:18-alpine` |
| PostgreSQL 资源限制 | 未设置单容器 limit；Docker Desktop 可用 28 逻辑 CPU、31,979 MiB 内存 |
| pgxpool `MaxConns` | 28 |
| 是否有其他高负载进程 | 未做独占隔离，在个人开发机上运行 |

完整测试从容器启动到清理共耗时 `315.527 s`。该时间包含 PostgreSQL 启动、migration、每组造数和正确性校验，不应当作物化吞吐耗时。

## 4. 运行命令

测试带有 `integration` build tag，并且还需要显式设置环境变量，普通 `go test` 不会误跑 50,000 条实验。

PowerShell：

```powershell
cd server
$env:RENICE_RUN_SCHEDULE_BENCHMARK = "1"
go test -tags=integration -run '^TestScheduleMaterializationBaseline$' -v ./internal/task -count=1 -timeout=45m |
  Tee-Object schedule-benchmark.txt
Remove-Item Env:RENICE_RUN_SCHEDULE_BENCHMARK
```

Bash：

```bash
cd server
RENICE_RUN_SCHEDULE_BENCHMARK=1 \
  go test -tags=integration \
  -run '^TestScheduleMaterializationBaseline$' \
  -v ./internal/task -count=1 -timeout=45m \
  | tee schedule-benchmark.txt
```

每组结果会输出一行：

```text
SCHEDULE_BENCHMARK schedules=<数量> materializers=<数量> seed=20260731 duration=<耗时> throughput=<吞吐量>_executions_per_second samples=<成功调用数> latency_p50=<耗时> latency_p95=<耗时> latency_p99=<耗时>
```

测试还会输出不含机器名的环境摘要和正确性核对结果：

```text
SCHEDULE_BENCHMARK_ENV go=<版本> os=<系统> arch=<架构> logical_cpus=<逻辑 CPU> pgxpool_max_conns=<连接数> postgres_image=postgres:18-alpine
SCHEDULE_BENCHMARK_CHECK schedules=<数量> closed=<数量> executions=<数量> distinct_schedules=<数量> duplicate_fires=<数量> remaining_due=<数量> created_events=<数量>
```

原始输出可以保存在本地，但提交仓库前应确认其中没有机器名、用户名或其他敏感信息。

## 5. 读取 EXPLAIN ANALYZE

测试最后会对 50,000 条到期 schedule 执行与 repository 相同的领取查询，并输出：

```sql
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT
    id, task_id, schedule_type, cron_expression,
    timezone, next_run_at
FROM task_schedules
WHERE enabled = TRUE
  AND next_run_at <= $1
ORDER BY next_run_at, id
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

本次 50,000 条到期 schedule 的实际计划：

```text
Limit  (cost=0.29..0.41 rows=1 width=87) (actual time=0.016..0.016 rows=1.00 loops=1)
  Buffers: shared hit=4
  ->  LockRows  (cost=0.29..5935.13 rows=49995 width=87) (actual time=0.015..0.015 rows=1.00 loops=1)
        Buffers: shared hit=4
        ->  Index Scan using idx_task_schedules_due on task_schedules  (cost=0.29..5435.18 rows=49995 width=87) (actual time=0.011..0.011 rows=1.00 loops=1)
              Index Cond: (next_run_at <= '2026-07-31 12:00:00+00'::timestamp with time zone)
              Filter: enabled
              Index Searches: 1
              Buffers: shared hit=3
Planning:
  Buffers: shared hit=50
Planning Time: 0.268 ms
Execution Time: 0.031 ms
```

阅读顺序：

1. 找到 `idx_task_schedules_due`，确认 partial index 被使用；测试也会自动检查这一点。
2. 看 `actual time`、`rows` 和 `loops`，确认领取一条记录实际扫描了多少行、执行了几次。
3. 看 `Buffers: shared hit/read`。`hit` 表示从 PostgreSQL buffer cache 读取，`read` 表示需要从底层存储读取。
4. 区分 `Planning Time` 和 `Execution Time`，当前优化重点是领取查询的执行路径。

`EXPLAIN ANALYZE` 会真实执行查询。这里执行的是只读 `SELECT ... FOR UPDATE`，语句结束后释放行锁，不会创建 execution 或修改 schedule。

本次计划明确使用了 `idx_task_schedules_due`，只进行一次 index search，并在 `LIMIT 1` 下返回一行。所有数据页都是 `shared hit`，因此 `0.031 ms` 代表 warm buffer cache 下的领取查询，不代表冷启动或真实磁盘读取延迟。

## 6. 如何形成结论

不要只看“4 个比 1 个快多少”。还要比较：

- 吞吐是否随 materializer 数增加而提升，还是被单条事务提交、索引更新或 WAL 写入限制。
- 2 个到 4 个 materializer 的边际收益是否明显下降。
- 并发提高时 P50/P95/P99 是否同步改善，还是吞吐提高但单次事务的尾延迟恶化。
- 提升并发后是否仍然满足无丢失、无重复。
- 1,000 到 50,000 条时，单条领取查询的计划是否保持稳定。

只有数据证明单条事务循环成为瓶颈后，下一步才考虑批量领取与批量物化。最小堆或时间轮解决的是内存中的到期查找问题，不能替代 PostgreSQL 中的持久化、幂等约束和恢复事实来源。

### 本次实测结论

- 单 materializer 在三种规模下保持约 `364-404 executions/s`；10,000 与 50,000 条分别为 `374.49` 和 `364.26 executions/s`，当前规模下没有出现数量级退化。
- 50,000 条时，2 个 materializer 相对 1 个提升约 `1.71x`，4 个提升约 `3.48x`；4 个相对 2 个约为 `2.04x`。这组略超线性的局部结果更可能受到单次实验波动影响，不能据此宣称线性或超线性扩展。
- 9 组 P50 位于 `2.4436-3.1344 ms`，P95 位于 `3.3437-4.3986 ms`，P99 位于 `4.0024-5.6069 ms`。并发提高显著增加总吞吐，但单次事务延迟没有同比下降，部分组合反而小幅上升。
- 9 组实验均满足 execution 数等于 schedule 数、重复 fire 为 0、剩余到期 schedule 为 0，证明当前 `FOR UPDATE SKIP LOCKED` 与唯一索引在本次并发范围内保持了正确性。
- 并发扩展未达到理想线性，现象与单条事务提交、WAL、索引更新和数据库连接并发成本相符，但本实验没有采集 `pg_stat_statements`、WAL 或 I/O 指标，不能断言其中某一项就是唯一瓶颈。

这组结果只能作为本地开发机基线。当前 Go 工具链是 `windows/386`，且 PostgreSQL 未设置独立 CPU/内存 limit；用于简历或部署容量结论前，应在目标 Linux `amd64` 环境固定资源，至少重复运行 3 次并报告中位数和波动范围。
