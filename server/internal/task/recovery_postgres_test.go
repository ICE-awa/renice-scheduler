//go:build integration

package task

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type recoveryFixture struct {
	execution *ScheduledExecution
	recoverAt time.Time
	workerID  string
}

func TestTaskRepository_RecoverExpiredAttempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	pool := startTestPostgres(t, ctx)
	repo := NewTaskRepository(pool)

	reset := func(t *testing.T) {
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
			t.Fatalf("reset test database: %v", err)
		}
	}

	t.Run("ACK timeout schedules retry after backoff", func(t *testing.T) {
		reset(t)

		fixture := seedRecoverableAttempt(
			t, ctx, pool, repo,
			false, // attempt 仍处于 scheduled，模拟 Worker 没有及时 ACK
			3,
			2,
		)

		result, err := repo.RecoverExpiredAttempt(
			ctx,
			RecoverExpiredAttemptInput{
				Now:     fixture.recoverAt,
				ActorID: "recovery-test",
			},
		)
		if err != nil {
			t.Fatalf("RecoverExpiredAttempt() error = %v", err)
		}

		if result.PreviousAttemptStatus != AttemptStatusScheduled ||
			result.AttemptStatus != AttemptStatusRejected {
			t.Fatalf("attempt transition = %q -> %q, want scheduled -> rejected",
				result.PreviousAttemptStatus, result.AttemptStatus)
		}
		if result.ExecutionStatus != StatusPending {
			t.Fatalf("execution status = %q, want pending", result.ExecutionStatus)
		}

		wantNextDispatchAt := fixture.recoverAt.Add(2 * time.Second)
		if result.NextDispatchAt == nil ||
			!result.NextDispatchAt.Equal(wantNextDispatchAt) {
			t.Fatalf("next_dispatch_at = %v, want %v",
				result.NextDispatchAt, wantNextDispatchAt)
		}

		// backoff 尚未结束时，不允许重新领取 execution。
		_, err = repo.ScheduleNextExecution(ctx, ScheduleNextExecutionInput{
			Now:           wantNextDispatchAt.Add(-time.Microsecond),
			AckDeadlineAt: wantNextDispatchAt.Add(time.Second),
			ActorID:       "scheduler-test",
		})
		if !errors.Is(err, ErrNoPendingExecution) {
			t.Fatalf("early ScheduleNextExecution() error = %v, want ErrNoPendingExecution", err)
		}

		// backoff 到期后，创建 attempt_no = 2 的新 attempt。
		retry, err := repo.ScheduleNextExecution(ctx, ScheduleNextExecutionInput{
			Now:           wantNextDispatchAt,
			AckDeadlineAt: wantNextDispatchAt.Add(time.Second),
			ActorID:       "scheduler-test",
		})
		if err != nil {
			t.Fatalf("retry ScheduleNextExecution() error = %v", err)
		}
		if retry.Attempt.Number != 2 {
			t.Fatalf("retry attempt number = %d, want 2", retry.Attempt.Number)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND event_type IN ('execution_retry_scheduled', 'attempt_ack_timeout')
`, fixture.execution.ID); count != 2 {
			t.Fatalf("recovery event count = %d, want 2", count)
		}
	})

	t.Run("running timeout schedules retry", func(t *testing.T) {
		reset(t)

		fixture := seedRecoverableAttempt(t, ctx, pool, repo, true, 3, 2)
		result, err := repo.RecoverExpiredAttempt(ctx, RecoverExpiredAttemptInput{
			Now:     fixture.recoverAt,
			ActorID: "recovery-test",
		})
		if err != nil {
			t.Fatalf("RecoverExpiredAttempt() error = %v", err)
		}

		if result.WorkerID != fixture.workerID {
			t.Fatalf("WorkerID = %q, want %q", result.WorkerID, fixture.workerID)
		}
		if result.PreviousAttemptStatus != AttemptStatusRunning ||
			result.AttemptStatus != AttemptStatusTimeout {
			t.Fatalf("attempt transition = %q -> %q, want running -> timeout",
				result.PreviousAttemptStatus, result.AttemptStatus)
		}
		if result.ExecutionStatus != StatusPending || result.NextDispatchAt == nil {
			t.Fatalf("recovery result = %+v, want pending retry", result)
		}

		var attemptStatus string
		var finishedAt *time.Time
		if err := pool.QueryRow(ctx, `
SELECT status, finished_at
FROM execution_attempts
WHERE id = $1
`, fixture.execution.Attempt.ID).Scan(&attemptStatus, &finishedAt); err != nil {
			t.Fatalf("query recovered attempt: %v", err)
		}
		if attemptStatus != string(AttemptStatusTimeout) || finishedAt == nil {
			t.Fatalf("attempt state = (%q, %v), want (timeout, non-null)",
				attemptStatus, finishedAt)
		}
	})

	t.Run("late ACK cannot mark attempt running", func(t *testing.T) {
		reset(t)

		fixture := seedRecoverableAttempt(t, ctx, pool, repo, false, 3, 2)
		err := repo.MarkExecutionRunning(ctx, MarkExecutionRunningInput{
			ExecutionID:  fixture.execution.ID,
			AttemptID:    fixture.execution.Attempt.ID,
			FencingToken: fixture.execution.Attempt.FencingToken,
			WorkerID:     "worker-late-ack",
			StartedAt:    fixture.recoverAt,
			DeadlineAt:   fixture.recoverAt.Add(30 * time.Second),
			ActorID:      "scheduler-test",
		})
		if !errors.Is(err, ErrAttemptStateConflict) {
			t.Fatalf("MarkExecutionRunning() error = %v, want ErrAttemptStateConflict", err)
		}

		var status string
		var workerID *string
		if err := pool.QueryRow(ctx, `
SELECT status, worker_id
FROM execution_attempts
WHERE id = $1
`, fixture.execution.Attempt.ID).Scan(&status, &workerID); err != nil {
			t.Fatalf("query attempt after late ACK: %v", err)
		}
		if status != string(AttemptStatusScheduled) || workerID != nil {
			t.Fatalf("attempt state = (%q, %v), want (scheduled, nil)", status, workerID)
		}
	})

	t.Run("retry budget exhausted moves execution to terminal state", func(t *testing.T) {
		reset(t)

		fixture := seedRecoverableAttempt(t, ctx, pool, repo, false, 1, 2)
		result, err := repo.RecoverExpiredAttempt(ctx, RecoverExpiredAttemptInput{
			Now:     fixture.recoverAt,
			ActorID: "recovery-test",
		})
		if err != nil {
			t.Fatalf("RecoverExpiredAttempt() error = %v", err)
		}

		if result.ExecutionStatus != StatusFailed {
			t.Fatalf("execution status = %q, want failed", result.ExecutionStatus)
		}
		if result.NextDispatchAt != nil {
			t.Fatalf("next_dispatch_at = %v, want nil for terminal execution", result.NextDispatchAt)
		}

		var status string
		var finishedAt *time.Time
		if err := pool.QueryRow(ctx, `
SELECT status, finished_at
FROM executions
WHERE id = $1
`, fixture.execution.ID).Scan(&status, &finishedAt); err != nil {
			t.Fatalf("query terminal execution: %v", err)
		}
		if status != string(StatusFailed) || finishedAt == nil {
			t.Fatalf("execution state = (%q, %v), want (failed, non-null)", status, finishedAt)
		}
	})

	t.Run("running timeout with exhausted budget ends as timeout", func(t *testing.T) {
		reset(t)

		fixture := seedRecoverableAttempt(t, ctx, pool, repo, true, 1, 2)
		result, err := repo.RecoverExpiredAttempt(ctx, RecoverExpiredAttemptInput{
			Now:     fixture.recoverAt,
			ActorID: "recovery-test",
		})
		if err != nil {
			t.Fatalf("RecoverExpiredAttempt() error = %v", err)
		}

		if result.ExecutionStatus != StatusTimeout || result.NextDispatchAt != nil {
			t.Fatalf("recovery result = %+v, want terminal timeout", result)
		}

		var status string
		var finishedAt *time.Time
		if err := pool.QueryRow(ctx, `
SELECT status, finished_at
FROM executions
WHERE id = $1
`, fixture.execution.ID).Scan(&status, &finishedAt); err != nil {
			t.Fatalf("query timeout execution: %v", err)
		}
		if status != string(StatusTimeout) || finishedAt == nil {
			t.Fatalf("execution state = (%q, %v), want (timeout, non-null)", status, finishedAt)
		}
	})

	t.Run("concurrent recovery handles one attempt only once", func(t *testing.T) {
		reset(t)

		fixture := seedRecoverableAttempt(t, ctx, pool, repo, false, 3, 2)

		type outcome struct {
			result *RecoveryResult
			err    error
		}

		start := make(chan struct{})
		outcomes := make(chan outcome, 2)

		for i := 0; i < 2; i++ {
			go func() {
				<-start
				result, err := repo.RecoverExpiredAttempt(ctx, RecoverExpiredAttemptInput{
					Now:     fixture.recoverAt,
					ActorID: "concurrent-recovery",
				})
				outcomes <- outcome{result: result, err: err}
			}()
		}

		close(start)

		successes := 0
		noRows := 0
		for i := 0; i < 2; i++ {
			var outcome outcome
			select {
			case outcome = <-outcomes:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for concurrent recovery")
			}

			switch {
			case outcome.err == nil && outcome.result != nil:
				successes++
			case errors.Is(outcome.err, ErrNoRecoverableAttempt):
				noRows++
			default:
				t.Fatalf("unexpected concurrent recovery outcome: %+v", outcome)
			}
		}

		if successes != 1 || noRows != 1 {
			t.Fatalf("concurrent outcomes = success:%d no-row:%d, want 1 and 1",
				successes, noRows)
		}
	})

	t.Run("late result cannot overwrite a newer attempt", func(t *testing.T) {
		reset(t)

		fixture := seedRecoverableAttempt(t, ctx, pool, repo, true, 3, 0)
		if _, err := repo.RecoverExpiredAttempt(ctx, RecoverExpiredAttemptInput{
			Now:     fixture.recoverAt,
			ActorID: "recovery-test",
		}); err != nil {
			t.Fatalf("RecoverExpiredAttempt() error = %v", err)
		}

		newAttempt, err := repo.ScheduleNextExecution(ctx, ScheduleNextExecutionInput{
			Now:           fixture.recoverAt,
			AckDeadlineAt: fixture.recoverAt.Add(time.Second),
			ActorID:       "scheduler-test",
		})
		if err != nil {
			t.Fatalf("ScheduleNextExecution() retry error = %v", err)
		}

		_, err = repo.FinalizeExecutionAttempt(ctx, FinalizeExecutionAttemptInput{
			ExecutionID:  fixture.execution.ID,
			AttemptID:    fixture.execution.Attempt.ID,
			FencingToken: fixture.execution.Attempt.FencingToken,
			Status:       StatusSuccess,
			Output:       []byte("late output"),
			FinishedAt:   fixture.recoverAt.Add(time.Second),
			WorkerID:     fixture.workerID,
		})
		if !errors.Is(err, ErrAttemptStateConflict) {
			t.Fatalf("late FinalizeExecutionAttempt() error = %v, want ErrAttemptStateConflict", err)
		}

		var executionStatus string
		if err := pool.QueryRow(ctx, `
SELECT status FROM executions WHERE id = $1
`, fixture.execution.ID).Scan(&executionStatus); err != nil {
			t.Fatalf("query execution after late result: %v", err)
		}
		if executionStatus != string(StatusScheduled) {
			t.Fatalf("execution status = %q, want scheduled", executionStatus)
		}

		var activeAttemptID string
		if err := pool.QueryRow(ctx, `
SELECT id
FROM execution_attempts
WHERE execution_id = $1
  AND status IN ('scheduled', 'running')
`, fixture.execution.ID).Scan(&activeAttemptID); err != nil {
			t.Fatalf("query active attempt: %v", err)
		}
		if activeAttemptID != newAttempt.Attempt.ID {
			t.Fatalf("active attempt = %q, want %q", activeAttemptID, newAttempt.Attempt.ID)
		}
	})
}

func seedRecoverableAttempt(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	repo *TaskRepository,
	running bool,
	maxAttempts int,
	retryBackoffSeconds int,
) recoveryFixture {
	t.Helper()

	recoverAt := time.Now().UTC().Truncate(time.Microsecond)
	taskID := insertTestTask(t, ctx, pool, true, false)

	// 修改 task 后再创建 execution，确保 execution 保存的是本测试需要的配置快照。
	_, err := pool.Exec(ctx, `
UPDATE tasks
SET max_attempts = $2,
    retry_backoff_seconds = $3
WHERE id = $1
`, taskID, maxAttempts, retryBackoffSeconds)
	if err != nil {
		t.Fatalf("configure recovery task: %v", err)
	}

	createInput := newManualExecutionInput(taskID, uuid.NewString())
	createInput.ScheduledAt = recoverAt.Add(-time.Minute)
	if _, err := repo.CreateManualExecution(ctx, createInput); err != nil {
		t.Fatalf("CreateManualExecution() error = %v", err)
	}

	scheduleAt := recoverAt.Add(-4 * time.Second)
	execution, err := repo.ScheduleNextExecution(ctx, ScheduleNextExecutionInput{
		Now:           scheduleAt,
		AckDeadlineAt: scheduleAt.Add(time.Second),
		ActorID:       "scheduler-test",
	})
	if err != nil {
		t.Fatalf("ScheduleNextExecution() error = %v", err)
	}

	fixture := recoveryFixture{
		execution: execution,
		recoverAt: recoverAt,
	}

	if running {
		fixture.workerID = "worker-recovery"
		startedAt := scheduleAt.Add(500 * time.Millisecond)

		if err := repo.MarkExecutionRunning(ctx, MarkExecutionRunningInput{
			ExecutionID:  execution.ID,
			AttemptID:    execution.Attempt.ID,
			FencingToken: execution.Attempt.FencingToken,
			WorkerID:     fixture.workerID,
			StartedAt:    startedAt,
			DeadlineAt:   recoverAt.Add(-time.Second),
			ActorID:      "scheduler-test",
		}); err != nil {
			t.Fatalf("MarkExecutionRunning() error = %v", err)
		}
	}

	return fixture
}
