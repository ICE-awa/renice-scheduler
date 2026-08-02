//go:build integration

package task

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	scheduleBenchmarkOptInEnv = "RENICE_RUN_SCHEDULE_BENCHMARK"
	scheduleBenchmarkSeed     = int64(20260731)
)

var scheduleBenchmarkNamespace = uuid.MustParse("7bf6916a-f052-4ac9-90a4-1fc1dac77382")

// TestScheduleMaterializationBaseline 是显式开启的性能实验，不属于普通 integration 测试。
// 它测量当前“一条 schedule 一个事务”的真实基线，并同时校验无丢失、无重复。
func TestScheduleMaterializationBaseline(t *testing.T) {
	if os.Getenv(scheduleBenchmarkOptInEnv) != "1" {
		t.Skipf("set %s=1 to run the schedule benchmark", scheduleBenchmarkOptInEnv)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Minute)
	t.Cleanup(cancel)

	pool := startTestPostgres(t, ctx)
	materializedAt := time.Date(2026, time.July, 31, 12, 0, 0, 0, time.UTC)
	t.Logf(
		"SCHEDULE_BENCHMARK_ENV go=%s os=%s arch=%s logical_cpus=%d pgxpool_max_conns=%d postgres_image=postgres:18-alpine",
		runtime.Version(),
		runtime.GOOS,
		runtime.GOARCH,
		runtime.NumCPU(),
		pool.Config().MaxConns,
	)

	for _, scheduleCount := range []int{1_000, 10_000, 50_000} {
		for _, materializerCount := range []int{1, 2, 4} {
			name := fmt.Sprintf(
				"%d_schedules/%d_materializers",
				scheduleCount,
				materializerCount,
			)
			t.Run(name, func(t *testing.T) {
				resetScheduleTestTables(t, ctx, pool)
				seedDueOnceSchedules(t, ctx, pool, scheduleCount, materializedAt)

				repo := NewTaskRepository(pool)
				startedAt := time.Now()
				measurement, err := drainDueSchedules(
					ctx,
					repo,
					materializedAt,
					materializerCount,
				)
				elapsed := time.Since(startedAt)
				if err != nil {
					t.Fatalf("drain due schedules: %v", err)
				}
				if measurement.count != scheduleCount {
					t.Fatalf(
						"materialized schedules = %d, want %d",
						measurement.count,
						scheduleCount,
					)
				}
				if len(measurement.latencies) != measurement.count {
					t.Fatalf(
						"latency samples = %d, want %d",
						len(measurement.latencies),
						measurement.count,
					)
				}

				assertScheduleBenchmarkState(
					t,
					ctx,
					pool,
					materializedAt,
					scheduleCount,
				)

				sort.Slice(measurement.latencies, func(left, right int) bool {
					return measurement.latencies[left] < measurement.latencies[right]
				})
				p50 := nearestRankDurationPercentile(measurement.latencies, 50)
				p95 := nearestRankDurationPercentile(measurement.latencies, 95)
				p99 := nearestRankDurationPercentile(measurement.latencies, 99)
				throughput := float64(measurement.count) / elapsed.Seconds()
				t.Logf(
					"SCHEDULE_BENCHMARK schedules=%d materializers=%d seed=%d duration=%s throughput=%.2f_executions_per_second samples=%d latency_p50=%s latency_p95=%s latency_p99=%s",
					scheduleCount,
					materializerCount,
					scheduleBenchmarkSeed,
					elapsed,
					throughput,
					len(measurement.latencies),
					p50,
					p95,
					p99,
				)
			})
		}
	}

	t.Run("claim_plan_50000_schedules", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)
		seedDueOnceSchedules(t, ctx, pool, 50_000, materializedAt)

		plan := explainDueScheduleClaim(t, ctx, pool, materializedAt)
		t.Logf("DUE_SCHEDULE_CLAIM_PLAN\n%s", plan)
		if !strings.Contains(plan, "idx_task_schedules_due") {
			t.Fatalf(
				"claim plan does not use idx_task_schedules_due:\n%s",
				plan,
			)
		}
	})
}

func seedDueOnceSchedules(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	scheduleCount int,
	materializedAt time.Time,
) {
	t.Helper()

	taskID := insertTestTask(t, ctx, pool, true, false)
	random := rand.New(rand.NewSource(scheduleBenchmarkSeed))
	inserted, err := pool.CopyFrom(
		ctx,
		pgx.Identifier{"task_schedules"},
		[]string{
			"id",
			"task_id",
			"schedule_type",
			"run_at",
			"timezone",
			"next_run_at",
			"enabled",
		},
		pgx.CopyFromSlice(scheduleCount, func(index int) ([]any, error) {
			// 固定 seed 让 1/2/4 materializer 面对相同的到期时间分布。
			offset := time.Duration(random.Int63n(int64(24 * time.Hour)))
			fireAt := materializedAt.Add(-offset).Truncate(time.Microsecond)
			scheduleID := uuid.NewSHA1(
				scheduleBenchmarkNamespace,
				[]byte(fmt.Sprintf("%d:%d", scheduleCount, index)),
			).String()

			return []any{
				scheduleID,
				taskID,
				ScheduleTypeOnce,
				fireAt,
				"UTC",
				fireAt,
				true,
			}, nil
		}),
	)
	if err != nil {
		t.Fatalf("seed due schedules: %v", err)
	}
	if inserted != int64(scheduleCount) {
		t.Fatalf("seeded schedules = %d, want %d", inserted, scheduleCount)
	}

	// COPY 后刷新统计信息，避免 EXPLAIN 因缺少表统计而产生不可比较的计划。
	if _, err := pool.Exec(ctx, "ANALYZE task_schedules"); err != nil {
		t.Fatalf("analyze task_schedules: %v", err)
	}
}

type materializerResult struct {
	count     int
	latencies []time.Duration
	err       error
}

type scheduleMaterializationMeasurement struct {
	count     int
	latencies []time.Duration
}

func drainDueSchedules(
	ctx context.Context,
	repo *TaskRepository,
	now time.Time,
	materializerCount int,
) (scheduleMaterializationMeasurement, error) {
	start := make(chan struct{})
	results := make(chan materializerResult, materializerCount)

	for index := range materializerCount {
		go func(materializerID int) {
			<-start
			count := 0
			// 每个 materializer 只写自己的 slice，避免共享锁干扰测量结果。
			latencies := make([]time.Duration, 0)
			for {
				callStartedAt := time.Now()
				result, err := repo.MaterializeNextDueSchedule(
					ctx,
					MaterializeNextDueScheduleInput{
						Now:     now,
						ActorID: fmt.Sprintf("benchmark-materializer-%d", materializerID),
					},
				)
				callElapsed := time.Since(callStartedAt)
				if errors.Is(err, ErrNoDueSchedule) {
					// 终止探测不属于成功物化，不能混入延迟分位数。
					results <- materializerResult{
						count:     count,
						latencies: latencies,
					}
					return
				}
				if err != nil {
					results <- materializerResult{
						count:     count,
						latencies: latencies,
						err: fmt.Errorf(
							"materializer %d: %w",
							materializerID,
							err,
						),
					}
					return
				}
				if result == nil || !result.Created || result.ScheduleType != ScheduleTypeOnce {
					results <- materializerResult{
						count:     count,
						latencies: latencies,
						err: fmt.Errorf(
							"materializer %d returned unexpected result %#v",
							materializerID,
							result,
						),
					}
					return
				}
				latencies = append(latencies, callElapsed)
				count++
			}
		}(index + 1)
	}

	close(start)
	measurement := scheduleMaterializationMeasurement{}
	var firstErr error
	for range materializerCount {
		result := <-results
		measurement.count += result.count
		measurement.latencies = append(measurement.latencies, result.latencies...)
		if firstErr == nil && result.err != nil {
			firstErr = result.err
		}
	}
	return measurement, firstErr
}

// nearestRankDurationPercentile 要求 samples 已按升序排列。
// nearest-rank 的第 p 百分位位置为 ceil(p * N / 100)，再换算成零基下标。
func nearestRankDurationPercentile(
	samples []time.Duration,
	percentile int,
) time.Duration {
	if len(samples) == 0 || percentile < 1 || percentile > 100 {
		return 0
	}

	rank := (percentile*len(samples) + 99) / 100
	return samples[rank-1]
}

func TestNearestRankDurationPercentile(t *testing.T) {
	t.Parallel()

	samples := []time.Duration{
		1 * time.Millisecond,
		2 * time.Millisecond,
		3 * time.Millisecond,
		4 * time.Millisecond,
	}
	testCases := []struct {
		name       string
		percentile int
		want       time.Duration
	}{
		{name: "p50", percentile: 50, want: 2 * time.Millisecond},
		{name: "p95", percentile: 95, want: 4 * time.Millisecond},
		{name: "p99", percentile: 99, want: 4 * time.Millisecond},
		{name: "p100", percentile: 100, want: 4 * time.Millisecond},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got := nearestRankDurationPercentile(samples, testCase.percentile)
			if got != testCase.want {
				t.Fatalf(
					"nearestRankDurationPercentile(%d) = %s, want %s",
					testCase.percentile,
					got,
					testCase.want,
				)
			}
		})
	}

	if got := nearestRankDurationPercentile(nil, 50); got != 0 {
		t.Fatalf("empty samples percentile = %s, want 0", got)
	}
	if got := nearestRankDurationPercentile(samples, 0); got != 0 {
		t.Fatalf("invalid percentile = %s, want 0", got)
	}
}

func assertScheduleBenchmarkState(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	materializedAt time.Time,
	want int,
) {
	t.Helper()

	var scheduleCount int64
	var closedScheduleCount int64
	var remainingDueCount int64
	var executionCount int64
	var distinctScheduleCount int64
	var duplicateFireCount int64
	var createdEventCount int64
	err := pool.QueryRow(ctx, `
SELECT
	(SELECT count(*) FROM task_schedules),
	(SELECT count(*)
	 FROM task_schedules
	 WHERE enabled = FALSE
	   AND next_run_at IS NULL
	   AND last_triggered_at IS NOT NULL),
	(SELECT count(*)
	 FROM task_schedules
	 WHERE enabled = TRUE
	   AND next_run_at <= $1),
	(SELECT count(*)
	 FROM executions
	 WHERE trigger_type = 'scheduled'),
	(SELECT count(DISTINCT schedule_id)
	 FROM executions
	 WHERE trigger_type = 'scheduled'),
	(SELECT count(*)
	 FROM (
		 SELECT schedule_id, scheduled_at
		 FROM executions
		 WHERE trigger_type = 'scheduled'
		 GROUP BY schedule_id, scheduled_at
		 HAVING count(*) > 1
	 ) AS duplicate_fires),
	(SELECT count(*)
	 FROM execution_events
	 WHERE event_type = 'execution_created')
	`, materializedAt).Scan(
		&scheduleCount,
		&closedScheduleCount,
		&remainingDueCount,
		&executionCount,
		&distinctScheduleCount,
		&duplicateFireCount,
		&createdEventCount,
	)
	if err != nil {
		t.Fatalf("query benchmark state: %v", err)
	}

	wantCount := int64(want)
	if scheduleCount != wantCount || closedScheduleCount != wantCount {
		t.Fatalf(
			"schedule state = total %d, closed %d, want %d",
			scheduleCount,
			closedScheduleCount,
			want,
		)
	}
	if remainingDueCount != 0 {
		t.Fatalf("remaining due schedules = %d, want 0", remainingDueCount)
	}
	if executionCount != wantCount || distinctScheduleCount != wantCount {
		t.Fatalf(
			"execution state = total %d, distinct schedules %d, want %d",
			executionCount,
			distinctScheduleCount,
			want,
		)
	}
	if duplicateFireCount != 0 {
		t.Fatalf("duplicate schedule fires = %d, want 0", duplicateFireCount)
	}
	if createdEventCount != wantCount {
		t.Fatalf("execution_created events = %d, want %d", createdEventCount, want)
	}
	t.Logf(
		"SCHEDULE_BENCHMARK_CHECK schedules=%d closed=%d executions=%d distinct_schedules=%d duplicate_fires=%d remaining_due=%d created_events=%d",
		scheduleCount,
		closedScheduleCount,
		executionCount,
		distinctScheduleCount,
		duplicateFireCount,
		remainingDueCount,
		createdEventCount,
	)
}

func explainDueScheduleClaim(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	now time.Time,
) string {
	t.Helper()

	rows, err := pool.Query(ctx, `
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT
	id, task_id, schedule_type, cron_expression,
	timezone, next_run_at
FROM task_schedules
WHERE enabled = TRUE
	AND next_run_at <= $1
ORDER BY next_run_at, id
FOR UPDATE SKIP LOCKED
LIMIT 1
	`, now)
	if err != nil {
		t.Fatalf("explain due schedule claim: %v", err)
	}
	defer rows.Close()

	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan explain line: %v", err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read explain plan: %v", err)
	}
	return strings.Join(lines, "\n")
}
