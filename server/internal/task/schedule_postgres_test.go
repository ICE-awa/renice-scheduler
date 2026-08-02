//go:build integration

package task

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestTaskRepositoryOnceSchedule(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	pool := startTestPostgres(t, ctx)
	repo := NewTaskRepository(pool)

	t.Run("creates an enabled once schedule", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		runAt := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
		record, err := repo.CreateOnceSchedule(ctx, CreateOnceScheduleInput{
			TaskID: taskID,
			RunAt:  runAt,
		})
		if err != nil {
			t.Fatalf("CreateOnceSchedule() error = %v", err)
		}
		if record.TaskID != taskID || record.ScheduleType != ScheduleTypeOnce || !record.Enabled {
			t.Fatalf("schedule record = %#v", record)
		}
		if record.RunAt == nil || !record.RunAt.Equal(runAt) ||
			record.NextRunAt == nil || !record.NextRunAt.Equal(runAt) {
			t.Fatalf("schedule times = run_at %v, next_run_at %v", record.RunAt, record.NextRunAt)
		}
	})

	t.Run("does not materialize a future schedule", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		runAt := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
		if _, err := repo.CreateOnceSchedule(ctx, CreateOnceScheduleInput{TaskID: taskID, RunAt: runAt}); err != nil {
			t.Fatalf("CreateOnceSchedule() error = %v", err)
		}

		_, err := repo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now: time.Now().UTC(), ActorID: "integration-test",
		})
		if !errors.Is(err, ErrNoDueSchedule) {
			t.Fatalf("MaterializeNextDueSchedule() error = %v, want ErrNoDueSchedule", err)
		}
	})

	t.Run("materializes the original fire time and closes the schedule", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		runAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
		schedule, err := repo.CreateOnceSchedule(ctx, CreateOnceScheduleInput{TaskID: taskID, RunAt: runAt})
		if err != nil {
			t.Fatalf("CreateOnceSchedule() error = %v", err)
		}
		materializedAt := time.Now().UTC().Truncate(time.Microsecond)

		result, err := repo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now: materializedAt, ActorID: "integration-test",
		})
		if err != nil {
			t.Fatalf("MaterializeNextDueSchedule() error = %v", err)
		}
		if !result.Created || result.ScheduleID != schedule.ID || result.TaskID != taskID {
			t.Fatalf("materialized execution = %#v", result)
		}
		if !result.ScheduledAt.Equal(runAt) {
			t.Fatalf("ScheduledAt = %v, want original run_at %v", result.ScheduledAt, runAt)
		}

		var enabled bool
		var nextRunAt *time.Time
		var lastTriggeredAt *time.Time
		if err := pool.QueryRow(ctx, `
SELECT enabled, next_run_at, last_triggered_at
FROM task_schedules
WHERE id = $1
		`, schedule.ID).Scan(&enabled, &nextRunAt, &lastTriggeredAt); err != nil {
			t.Fatalf("query schedule state: %v", err)
		}
		if enabled || nextRunAt != nil || lastTriggeredAt == nil || !lastTriggeredAt.Equal(materializedAt) {
			t.Fatalf("closed schedule = enabled %t, next %v, last %v", enabled, nextRunAt, lastTriggeredAt)
		}

		var scheduleID string
		var status string
		var scheduledAt time.Time
		var nextDispatchAt time.Time
		if err := pool.QueryRow(ctx, `
SELECT schedule_id, status, scheduled_at, next_dispatch_at
FROM executions
WHERE id = $1
		`, result.ExecutionID).Scan(&scheduleID, &status, &scheduledAt, &nextDispatchAt); err != nil {
			t.Fatalf("query materialized execution: %v", err)
		}
		if scheduleID != schedule.ID || status != string(StatusPending) ||
			!scheduledAt.Equal(runAt) || !nextDispatchAt.Equal(runAt) {
			t.Fatalf("execution snapshot = schedule %q, status %q, scheduled %v, dispatch %v",
				scheduleID, status, scheduledAt, nextDispatchAt)
		}
		if got := queryCount(t, ctx, pool, `
SELECT count(*) FROM execution_events
WHERE execution_id = $1 AND event_type = 'execution_created'
		`, result.ExecutionID); got != 1 {
			t.Fatalf("execution_created event count = %d, want 1", got)
		}

		restartedRepo := NewTaskRepository(pool)
		_, err = restartedRepo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now: materializedAt.Add(time.Second), ActorID: "integration-test",
		})
		if !errors.Is(err, ErrNoDueSchedule) {
			t.Fatalf("second materialization error = %v, want ErrNoDueSchedule", err)
		}
	})

	t.Run("manual and scheduled executions use separate idempotency namespaces", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		runAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
		schedule, err := repo.CreateOnceSchedule(ctx, CreateOnceScheduleInput{
			TaskID: taskID,
			RunAt:  runAt,
		})
		if err != nil {
			t.Fatalf("CreateOnceSchedule() error = %v", err)
		}

		sharedKey := "schedule:" + schedule.ID + ":" + runAt.UTC().Format(time.RFC3339Nano)
		manualInput := newManualExecutionInput(taskID, sharedKey)
		manual, err := repo.CreateManualExecution(ctx, manualInput)
		if err != nil {
			t.Fatalf("CreateManualExecution() error = %v", err)
		}

		scheduled, err := repo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now:     time.Now().UTC(),
			ActorID: "integration-test",
		})
		if err != nil {
			t.Fatalf("MaterializeNextDueSchedule() error = %v", err)
		}
		if !scheduled.Created {
			t.Fatal("scheduled execution Created = false, want true")
		}
		if manual.ID == scheduled.ExecutionID {
			t.Fatalf("manual and scheduled execution share ID %q", manual.ID)
		}

		replayed, err := repo.CreateManualExecution(ctx, manualInput)
		if err != nil {
			t.Fatalf("replayed CreateManualExecution() error = %v", err)
		}
		if replayed.ID != manual.ID || replayed.Created {
			t.Fatalf("replayed manual execution = %#v, want existing ID %q", replayed, manual.ID)
		}

		if got := queryCount(t, ctx, pool, `
SELECT count(*)
FROM executions
WHERE idempotency_key = $1
	AND trigger_type = 'manual'
	AND id = $2
		`, sharedKey, manual.ID); got != 1 {
			t.Fatalf("manual execution count = %d, want 1", got)
		}
		if got := queryCount(t, ctx, pool, `
SELECT count(*)
FROM executions
WHERE idempotency_key = $1
	AND trigger_type = 'scheduled'
	AND id = $2
		`, sharedKey, scheduled.ExecutionID); got != 1 {
			t.Fatalf("scheduled execution count = %d, want 1", got)
		}
	})

	t.Run("concurrent materializers create one execution", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		runAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
		schedule, err := repo.CreateOnceSchedule(ctx, CreateOnceScheduleInput{TaskID: taskID, RunAt: runAt})
		if err != nil {
			t.Fatalf("CreateOnceSchedule() error = %v", err)
		}

		type callResult struct {
			result *MaterializedExecution
			err    error
		}
		start := make(chan struct{})
		results := make(chan callResult, 2)
		for range 2 {
			go func() {
				<-start
				result, err := repo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
					Now: time.Now().UTC(), ActorID: "concurrent-materializer",
				})
				results <- callResult{result: result, err: err}
			}()
		}
		close(start)

		first := <-results
		second := <-results
		successes := 0
		noDue := 0
		for _, call := range []callResult{first, second} {
			switch {
			case call.err == nil:
				successes++
				if call.result == nil || call.result.ScheduleID != schedule.ID {
					t.Fatalf("unexpected materialization result: %#v", call.result)
				}
			case errors.Is(call.err, ErrNoDueSchedule):
				noDue++
			default:
				t.Fatalf("concurrent materialization error = %v", call.err)
			}
		}
		if successes != 1 || noDue != 1 {
			t.Fatalf("concurrent results = successes %d, no due %d", successes, noDue)
		}
		if got := queryCount(t, ctx, pool, `
SELECT count(*) FROM executions
WHERE schedule_id = $1 AND scheduled_at = $2
		`, schedule.ID, runAt); got != 1 {
			t.Fatalf("scheduled execution count = %d, want 1", got)
		}
	})

	t.Run("unavailable task closes due schedule without execution", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		runAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
		schedule, err := repo.CreateOnceSchedule(ctx, CreateOnceScheduleInput{TaskID: taskID, RunAt: runAt})
		if err != nil {
			t.Fatalf("CreateOnceSchedule() error = %v", err)
		}
		if _, err := pool.Exec(ctx, `UPDATE tasks SET enabled = FALSE WHERE id = $1`, taskID); err != nil {
			t.Fatalf("disable task: %v", err)
		}

		_, err = repo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now: time.Now().UTC(), ActorID: "integration-test",
		})
		if !errors.Is(err, ErrTaskUnavailable) {
			t.Fatalf("MaterializeNextDueSchedule() error = %v, want ErrTaskUnavailable", err)
		}
		if got := queryCount(t, ctx, pool, `SELECT count(*) FROM executions WHERE schedule_id = $1`, schedule.ID); got != 0 {
			t.Fatalf("execution count = %d, want 0", got)
		}

		var enabled bool
		var nextRunAt *time.Time
		var lastTriggeredAt *time.Time
		if err := pool.QueryRow(ctx, `SELECT enabled, next_run_at, last_triggered_at FROM task_schedules WHERE id = $1`, schedule.ID).Scan(&enabled, &nextRunAt, &lastTriggeredAt); err != nil {
			t.Fatalf("query closed schedule: %v", err)
		}
		if enabled || nextRunAt != nil || lastTriggeredAt != nil {
			t.Fatalf("unavailable schedule state: enabled %t, next %v, last triggered %v", enabled, nextRunAt, lastTriggeredAt)
		}
	})
}

func TestTaskRepositoryCronSchedule(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	pool := startTestPostgres(t, ctx)
	repo := NewTaskRepository(pool)

	t.Run("creates cron schedule with first next run", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		nextRunAt := time.Date(2026, time.July, 30, 1, 0, 0, 0, time.UTC)
		record, err := repo.CreateCronSchedule(ctx, CreateCronScheduleInput{
			TaskID:         taskID,
			CronExpression: "0 9 * * *",
			Timezone:       "Asia/Shanghai",
			NextRunAt:      nextRunAt,
		})
		if err != nil {
			t.Fatalf("CreateCronSchedule() error = %v", err)
		}
		if record.ScheduleType != ScheduleTypeCron ||
			record.CronExpression == nil || *record.CronExpression != "0 9 * * *" ||
			record.RunAt != nil || record.Timezone != "Asia/Shanghai" ||
			record.NextRunAt == nil || !record.NextRunAt.Equal(nextRunAt) ||
			!record.Enabled {
			t.Fatalf("cron schedule record = %#v", record)
		}
	})

	t.Run("materializes due fire and advances cron", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		fireAt := time.Date(2026, time.July, 30, 1, 0, 0, 0, time.UTC)
		schedule, err := repo.CreateCronSchedule(ctx, CreateCronScheduleInput{
			TaskID:         taskID,
			CronExpression: "0 9 * * *",
			Timezone:       "Asia/Shanghai",
			NextRunAt:      fireAt,
		})
		if err != nil {
			t.Fatalf("CreateCronSchedule() error = %v", err)
		}

		materializedAt := time.Date(2026, time.July, 30, 1, 5, 0, 0, time.UTC)
		result, err := repo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now: materializedAt, ActorID: "integration-test",
		})
		if err != nil {
			t.Fatalf("MaterializeNextDueSchedule() error = %v", err)
		}
		wantNext := time.Date(2026, time.July, 31, 1, 0, 0, 0, time.UTC)
		if result.ScheduleType != ScheduleTypeCron ||
			!result.ScheduledAt.Equal(fireAt) ||
			result.NextRunAt == nil || !result.NextRunAt.Equal(wantNext) {
			t.Fatalf("materialized cron execution = %#v", result)
		}

		var enabled bool
		var nextRunAt time.Time
		var lastTriggeredAt time.Time
		if err := pool.QueryRow(ctx, `
SELECT enabled, next_run_at, last_triggered_at
FROM task_schedules
WHERE id = $1
		`, schedule.ID).Scan(&enabled, &nextRunAt, &lastTriggeredAt); err != nil {
			t.Fatalf("query advanced cron schedule: %v", err)
		}
		if !enabled || !nextRunAt.Equal(wantNext) || !lastTriggeredAt.Equal(materializedAt) {
			t.Fatalf("advanced cron state = enabled %t, next %v, last %v", enabled, nextRunAt, lastTriggeredAt)
		}

		secondMaterializedAt := wantNext.Add(time.Minute)
		second, err := repo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now: secondMaterializedAt, ActorID: "integration-test",
		})
		if err != nil {
			t.Fatalf("second MaterializeNextDueSchedule() error = %v", err)
		}
		wantThird := time.Date(2026, time.August, 1, 1, 0, 0, 0, time.UTC)
		if second.ExecutionID == result.ExecutionID ||
			!second.ScheduledAt.Equal(wantNext) ||
			second.NextRunAt == nil || !second.NextRunAt.Equal(wantThird) {
			t.Fatalf("second cron materialization = %#v", second)
		}
		if got := queryCount(t, ctx, pool, `SELECT count(*) FROM executions WHERE schedule_id = $1`, schedule.ID); got != 2 {
			t.Fatalf("cron execution count = %d, want 2", got)
		}
	})

	t.Run("coalesces missed fires after restart", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		firstMissedAt := time.Date(2026, time.July, 30, 1, 0, 0, 0, time.UTC)
		schedule, err := repo.CreateCronSchedule(ctx, CreateCronScheduleInput{
			TaskID:         taskID,
			CronExpression: "*/5 * * * *",
			Timezone:       "UTC",
			NextRunAt:      firstMissedAt,
		})
		if err != nil {
			t.Fatalf("CreateCronSchedule() error = %v", err)
		}

		restartedRepo := NewTaskRepository(pool)
		recoveredAt := time.Date(2026, time.July, 30, 2, 2, 0, 0, time.UTC)
		result, err := restartedRepo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now: recoveredAt, ActorID: "restarted-scheduler",
		})
		if err != nil {
			t.Fatalf("MaterializeNextDueSchedule() error = %v", err)
		}
		wantNext := time.Date(2026, time.July, 30, 2, 5, 0, 0, time.UTC)
		if !result.ScheduledAt.Equal(firstMissedAt) ||
			result.NextRunAt == nil || !result.NextRunAt.Equal(wantNext) {
			t.Fatalf("coalesced result = %#v", result)
		}

		_, err = restartedRepo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now: recoveredAt, ActorID: "restarted-scheduler",
		})
		if !errors.Is(err, ErrNoDueSchedule) {
			t.Fatalf("second recovery error = %v, want ErrNoDueSchedule", err)
		}
		if got := queryCount(t, ctx, pool, `SELECT count(*) FROM executions WHERE schedule_id = $1`, schedule.ID); got != 1 {
			t.Fatalf("coalesced execution count = %d, want 1", got)
		}
	})

	t.Run("concurrent materializers create one cron fire", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		fireAt := time.Date(2026, time.July, 30, 1, 0, 0, 0, time.UTC)
		schedule, err := repo.CreateCronSchedule(ctx, CreateCronScheduleInput{
			TaskID: taskID, CronExpression: "0 * * * *",
			Timezone: "UTC", NextRunAt: fireAt,
		})
		if err != nil {
			t.Fatalf("CreateCronSchedule() error = %v", err)
		}

		type callResult struct {
			result *MaterializedExecution
			err    error
		}
		start := make(chan struct{})
		results := make(chan callResult, 2)
		for range 2 {
			go func() {
				<-start
				result, err := repo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
					Now: fireAt.Add(time.Minute), ActorID: "concurrent-materializer",
				})
				results <- callResult{result: result, err: err}
			}()
		}
		close(start)

		successes := 0
		noDue := 0
		for range 2 {
			call := <-results
			switch {
			case call.err == nil:
				successes++
			case errors.Is(call.err, ErrNoDueSchedule):
				noDue++
			default:
				t.Fatalf("concurrent materialization error = %v", call.err)
			}
		}
		if successes != 1 || noDue != 1 {
			t.Fatalf("concurrent results = successes %d, no due %d", successes, noDue)
		}
		if got := queryCount(t, ctx, pool, `
SELECT count(*) FROM executions
WHERE schedule_id = $1 AND scheduled_at = $2
		`, schedule.ID, fireAt); got != 1 {
			t.Fatalf("cron fire execution count = %d, want 1", got)
		}
	})

	t.Run("invalid stored cron is closed without execution", func(t *testing.T) {
		resetScheduleTestTables(t, ctx, pool)

		taskID := insertTestTask(t, ctx, pool, true, false)
		dueAt := time.Date(2026, time.July, 30, 1, 0, 0, 0, time.UTC)
		schedule, err := repo.CreateCronSchedule(ctx, CreateCronScheduleInput{
			TaskID: taskID, CronExpression: "invalid cron",
			Timezone: "UTC", NextRunAt: dueAt,
		})
		if err != nil {
			t.Fatalf("CreateCronSchedule() error = %v", err)
		}

		_, err = repo.MaterializeNextDueSchedule(ctx, MaterializeNextDueScheduleInput{
			Now: dueAt.Add(time.Minute), ActorID: "integration-test",
		})
		if !errors.Is(err, ErrInvalidScheduleConfiguration) {
			t.Fatalf("MaterializeNextDueSchedule() error = %v, want ErrInvalidScheduleConfiguration", err)
		}

		var enabled bool
		var nextRunAt *time.Time
		if err := pool.QueryRow(ctx, `
SELECT enabled, next_run_at
FROM task_schedules
WHERE id = $1
		`, schedule.ID).Scan(&enabled, &nextRunAt); err != nil {
			t.Fatalf("query invalid cron schedule: %v", err)
		}
		if enabled || nextRunAt != nil {
			t.Fatalf("invalid cron state = enabled %t, next %v", enabled, nextRunAt)
		}
		if got := queryCount(t, ctx, pool, `SELECT count(*) FROM executions WHERE schedule_id = $1`, schedule.ID); got != 0 {
			t.Fatalf("invalid cron execution count = %d, want 0", got)
		}
	})
}

func resetScheduleTestTables(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
) {
	t.Helper()
	_, err := pool.Exec(ctx, `
TRUNCATE TABLE
	execution_events,
	execution_attempts,
	executions,
	task_schedules,
	tasks
RESTART IDENTITY
	`)
	if err != nil {
		t.Fatalf("reset schedule test tables: %v", err)
	}
}
