//go:build integration

package task

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ICE-awa/renice-scheduler/migrations"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestTaskRepository_CreateManualExecution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	pool := startTestPostgres(t, ctx)
	repo := NewTaskRepository(pool)

	t.Run("creates execution and event", func(t *testing.T) {
		taskID := insertTestTask(t, ctx, pool, true, false)
		input := newManualExecutionInput(taskID, uuid.NewString())

		record, err := repo.CreateManualExecution(ctx, input)
		if err != nil {
			t.Fatalf("CreateManualExecution() error = %v", err)
		}

		if record.ID == "" {
			t.Fatal("execution ID is empty")
		}
		if record.TaskID != taskID {
			t.Fatalf("TaskID = %q, want %q", record.TaskID, taskID)
		}
		if record.Status != StatusPending {
			t.Fatalf("Status = %q, want %q", record.Status, StatusPending)
		}
		if !record.ScheduledAt.Equal(input.ScheduledAt) {
			t.Fatalf("ScheduledAt = %v, want %v", record.ScheduledAt, input.ScheduledAt)
		}

		assertExecutionSnapshot(t, ctx, pool, record.ID)

		if got := queryCount(t, ctx, pool,
			`SELECT count(*) FROM execution_events WHERE execution_id = $1`,
			record.ID,
		); got != 1 {
			t.Fatalf("execution event count = %d, want 1", got)
		}
	})

	t.Run("same idempotency key returns existing execution", func(t *testing.T) {
		taskID := insertTestTask(t, ctx, pool, true, false)
		input := newManualExecutionInput(taskID, uuid.NewString())

		first, err := repo.CreateManualExecution(ctx, input)
		if err != nil {
			t.Fatalf("first CreateManualExecution() error = %v", err)
		}

		second, err := repo.CreateManualExecution(ctx, input)
		if err != nil {
			t.Fatalf("second CreateManualExecution() error = %v", err)
		}

		if first.ID != second.ID {
			t.Fatalf("execution IDs differ: %q != %q", first.ID, second.ID)
		}

		if got := queryCount(t, ctx, pool,
			`SELECT count(*) FROM executions WHERE idempotency_key = $1`,
			input.IdempotencyKey,
		); got != 1 {
			t.Fatalf("execution count = %d, want 1", got)
		}

		if got := queryCount(t, ctx, pool,
			`SELECT count(*) FROM execution_events WHERE execution_id = $1`,
			first.ID,
		); got != 1 {
			t.Fatalf("execution event count = %d, want 1", got)
		}
	})

	replayAfterTaskChangeCases := []struct {
		name       string
		updateTask string
	}{
		{
			name:       "disabled",
			updateTask: `UPDATE tasks SET enabled = false WHERE id = $1`,
		},
		{
			name:       "archived",
			updateTask: `UPDATE tasks SET enabled = false, archived_at = now() WHERE id = $1`,
		},
	}

	for _, testCase := range replayAfterTaskChangeCases {
		t.Run("replays execution after task is "+testCase.name, func(t *testing.T) {
			taskID := insertTestTask(t, ctx, pool, true, false)
			input := newManualExecutionInput(taskID, uuid.NewString())

			first, err := repo.CreateManualExecution(ctx, input)
			if err != nil {
				t.Fatalf("first CreateManualExecution() error = %v", err)
			}
			if !first.Created {
				t.Fatal("first execution Created = false, want true")
			}

			if _, err := pool.Exec(ctx, testCase.updateTask, taskID); err != nil {
				t.Fatalf("update task: %v", err)
			}

			replayed, err := repo.CreateManualExecution(ctx, input)
			if err != nil {
				t.Fatalf("replayed CreateManualExecution() error = %v", err)
			}
			if replayed.ID != first.ID {
				t.Fatalf("replayed execution ID = %q, want %q", replayed.ID, first.ID)
			}
			if replayed.Created {
				t.Fatal("replayed execution Created = true, want false")
			}

			if got := queryCount(t, ctx, pool,
				`SELECT count(*) FROM execution_events WHERE execution_id = $1`,
				first.ID,
			); got != 1 {
				t.Fatalf("execution event count = %d, want 1", got)
			}
		})
	}

	t.Run("same idempotency key cannot belong to another task", func(t *testing.T) {
		firstTaskID := insertTestTask(t, ctx, pool, true, false)
		secondTaskID := insertTestTask(t, ctx, pool, true, false)
		key := uuid.NewString()

		_, err := repo.CreateManualExecution(
			ctx,
			newManualExecutionInput(firstTaskID, key),
		)
		if err != nil {
			t.Fatalf("first CreateManualExecution() error = %v", err)
		}

		_, err = repo.CreateManualExecution(
			ctx,
			newManualExecutionInput(secondTaskID, key),
		)
		if !errors.Is(err, ErrIdempotencyConflict) {
			t.Fatalf("error = %v, want ErrIdempotencyConflict", err)
		}

		if got := queryCount(t, ctx, pool,
			`SELECT count(*) FROM executions WHERE idempotency_key = $1`,
			key,
		); got != 1 {
			t.Fatalf("execution count = %d, want 1", got)
		}
	})

	t.Run("missing task is rejected", func(t *testing.T) {
		input := newManualExecutionInput(uuid.NewString(), uuid.NewString())

		_, err := repo.CreateManualExecution(ctx, input)
		if !errors.Is(err, ErrTaskNotFound) {
			t.Fatalf("error = %v, want ErrTaskNotFound", err)
		}

		if got := queryCount(t, ctx, pool,
			`SELECT count(*) FROM executions WHERE idempotency_key = $1`,
			input.IdempotencyKey,
		); got != 0 {
			t.Fatalf("execution count = %d, want 0", got)
		}
	})

	unavailableCases := []struct {
		name     string
		enabled  bool
		archived bool
	}{
		{name: "disabled task", enabled: false},
		{name: "archived task", enabled: false, archived: true},
	}

	for _, testCase := range unavailableCases {
		t.Run(testCase.name, func(t *testing.T) {
			taskID := insertTestTask(
				t,
				ctx,
				pool,
				testCase.enabled,
				testCase.archived,
			)
			input := newManualExecutionInput(taskID, uuid.NewString())

			_, err := repo.CreateManualExecution(ctx, input)
			if !errors.Is(err, ErrTaskUnavailable) {
				t.Fatalf("error = %v, want ErrTaskUnavailable", err)
			}

			if got := queryCount(t, ctx, pool,
				`SELECT count(*) FROM executions WHERE idempotency_key = $1`,
				input.IdempotencyKey,
			); got != 0 {
				t.Fatalf("execution count = %d, want 0", got)
			}
		})
	}
}

func TestTaskRepository_ScheduleNextExecution(t *testing.T) {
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

	t.Run("schedules earliest due execution", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		taskID := insertTestTask(t, ctx, pool, true, false)

		laterInput := newManualExecutionInput(taskID, uuid.NewString())
		laterInput.ScheduledAt = now.Add(-time.Minute)
		later, err := repo.CreateManualExecution(ctx, laterInput)
		if err != nil {
			t.Fatalf("create later execution: %v", err)
		}

		earlierInput := newManualExecutionInput(taskID, uuid.NewString())
		earlierInput.ScheduledAt = now.Add(-2 * time.Minute)
		earlier, err := repo.CreateManualExecution(ctx, earlierInput)
		if err != nil {
			t.Fatalf("create earlier execution: %v", err)
		}

		got, err := repo.ScheduleNextExecution(
			ctx,
			ScheduleNextExecutionInput{
				Now:           now,
				AckDeadlineAt: now.Add(time.Second),
				ActorID:       "scheduler-test",
			},
		)
		if err != nil {
			t.Fatalf("ScheduleNextExecution() error = %v", err)
		}

		if got.ID != earlier.ID {
			t.Fatalf("scheduled ID = %q, want earliest %q", got.ID, earlier.ID)
		}
		if got.ID == later.ID {
			t.Fatal("later execution was scheduled before earlier execution")
		}
		if got.Status != StatusScheduled {
			t.Fatalf("status = %q, want %q", got.Status, StatusScheduled)
		}
		if got.Attempt.ID == "" {
			t.Fatal("attempt ID is empty")
		}
		if got.Attempt.Number != 1 {
			t.Fatalf("attempt number = %d, want 1", got.Attempt.Number)
		}
		if got.Attempt.Status != AttemptStatusScheduled {
			t.Fatalf(
				"attempt status = %q, want %q",
				got.Attempt.Status,
				AttemptStatusScheduled,
			)
		}
		if got.Attempt.FencingToken <= 0 {
			t.Fatalf(
				"attempt fencing token = %d, want positive",
				got.Attempt.FencingToken,
			)
		}
		if got.Attempt.CreatedAt.IsZero() {
			t.Fatal("attempt CreatedAt is zero")
		}

		assertScheduledAttempt(t, ctx, pool, got)

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND event_type = 'execution_scheduled'
`, got.ID); count != 1 {
			t.Fatalf("scheduled event count = %d, want 1", count)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND attempt_id = $2
  AND entity_type = 'attempt'
  AND event_type = 'attempt_created'
  AND from_status IS NULL
  AND to_status = 'scheduled'
`, got.ID, got.Attempt.ID); count != 1 {
			t.Fatalf("attempt created event count = %d, want 1", count)
		}
	})

	t.Run("future execution is not scheduled", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		taskID := insertTestTask(t, ctx, pool, true, false)

		input := newManualExecutionInput(taskID, uuid.NewString())
		input.ScheduledAt = now.Add(time.Hour)

		record, err := repo.CreateManualExecution(ctx, input)
		if err != nil {
			t.Fatalf("CreateManualExecution() error = %v", err)
		}

		_, err = repo.ScheduleNextExecution(
			ctx,
			ScheduleNextExecutionInput{
				Now:           now,
				AckDeadlineAt: now.Add(time.Second),
			},
		)
		if !errors.Is(err, ErrNoPendingExecution) {
			t.Fatalf("error = %v, want ErrNoPendingExecution", err)
		}

		var status string
		err = pool.QueryRow(
			ctx,
			`SELECT status FROM executions WHERE id = $1`,
			record.ID,
		).Scan(&status)
		if err != nil {
			t.Fatalf("query execution status: %v", err)
		}
		if status != string(StatusPending) {
			t.Fatalf("status = %q, want pending", status)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_attempts
WHERE execution_id = $1
`, record.ID); count != 0 {
			t.Fatalf("execution attempt count = %d, want 0", count)
		}
	})

	t.Run("concurrent schedulers claim different executions", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		taskID := insertTestTask(t, ctx, pool, true, false)

		for range 2 {
			input := newManualExecutionInput(taskID, uuid.NewString())
			input.ScheduledAt = now.Add(-time.Minute)

			if _, err := repo.CreateManualExecution(ctx, input); err != nil {
				t.Fatalf("CreateManualExecution() error = %v", err)
			}
		}

		type result struct {
			execution *ScheduledExecution
			err       error
		}

		start := make(chan struct{})
		results := make(chan result, 2)

		for range 2 {
			go func() {
				<-start
				execution, err := repo.ScheduleNextExecution(
					ctx,
					ScheduleNextExecutionInput{
						Now:           now,
						AckDeadlineAt: now.Add(time.Second),
						ActorID:       "concurrent-scheduler",
					},
				)
				results <- result{execution: execution, err: err}
			}()
		}

		close(start)

		first := <-results
		second := <-results

		if first.err != nil {
			t.Fatalf("first scheduler error = %v", first.err)
		}
		if second.err != nil {
			t.Fatalf("second scheduler error = %v", second.err)
		}
		if first.execution.ID == second.execution.ID {
			t.Fatalf(
				"both schedulers claimed execution %q",
				first.execution.ID,
			)
		}
		if first.execution.Attempt.ID == second.execution.Attempt.ID {
			t.Fatalf(
				"both schedulers created attempt %q",
				first.execution.Attempt.ID,
			)
		}
		if first.execution.Attempt.FencingToken <= 0 ||
			second.execution.Attempt.FencingToken <= 0 {
			t.Fatalf(
				"fencing tokens = (%d, %d), want both positive",
				first.execution.Attempt.FencingToken,
				second.execution.Attempt.FencingToken,
			)
		}
		if first.execution.Attempt.FencingToken ==
			second.execution.Attempt.FencingToken {
			t.Fatalf(
				"both schedulers received fencing token %d",
				first.execution.Attempt.FencingToken,
			)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM executions
WHERE status = 'scheduled'
`); count != 2 {
			t.Fatalf("scheduled execution count = %d, want 2", count)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_attempts
WHERE status = 'scheduled'
`); count != 2 {
			t.Fatalf("scheduled attempt count = %d, want 2", count)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE entity_type = 'attempt'
  AND event_type = 'attempt_created'
`); count != 2 {
			t.Fatalf("attempt created event count = %d, want 2", count)
		}
	})

	t.Run("rolls back when an active attempt already exists", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		taskID := insertTestTask(t, ctx, pool, true, false)

		input := newManualExecutionInput(taskID, uuid.NewString())
		input.ScheduledAt = now.Add(-time.Minute)

		execution, err := repo.CreateManualExecution(ctx, input)
		if err != nil {
			t.Fatalf("CreateManualExecution() error = %v", err)
		}

		// 人为制造“Pending execution 已有 active attempt”的不一致数据，
		// 让 ScheduleNextExecution 在创建新 attempt 时触发部分唯一索引冲突。
		_, err = pool.Exec(ctx, `
INSERT INTO execution_attempts (
	id, execution_id, attempt_no, status, ack_deadline_at
) VALUES (
	$1, $2, 1, 'scheduled', $3
)
`, uuid.NewString(), execution.ID, now.Add(time.Second))
		if err != nil {
			t.Fatalf("seed active execution attempt: %v", err)
		}

		_, err = repo.ScheduleNextExecution(
			ctx,
			ScheduleNextExecutionInput{
				Now:           now,
				AckDeadlineAt: now.Add(time.Second),
				ActorID:       "rollback-test",
			},
		)
		if err == nil {
			t.Fatal("ScheduleNextExecution() error = nil, want unique conflict")
		}

		var status string
		err = pool.QueryRow(ctx, `
SELECT status
FROM executions
WHERE id = $1
`, execution.ID).Scan(&status)
		if err != nil {
			t.Fatalf("query execution status after rollback: %v", err)
		}
		if status != string(StatusPending) {
			t.Fatalf(
				"execution status = %q, want pending after rollback",
				status,
			)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_attempts
WHERE execution_id = $1
`, execution.ID); count != 1 {
			t.Fatalf("execution attempt count = %d, want original 1", count)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND event_type IN ('execution_scheduled', 'attempt_created')
`, execution.ID); count != 0 {
			t.Fatalf("scheduling event count = %d, want 0 after rollback", count)
		}
	})
}

func TestTaskRepository_ExecutionLifecycle(t *testing.T) {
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

	scheduleExecution := func(
		t *testing.T,
		now time.Time,
	) *ScheduledExecution {
		t.Helper()

		taskID := insertTestTask(t, ctx, pool, true, false)
		createInput := newManualExecutionInput(taskID, uuid.NewString())
		createInput.ScheduledAt = now.Add(-time.Minute)

		if _, err := repo.CreateManualExecution(ctx, createInput); err != nil {
			t.Fatalf("CreateManualExecution() error = %v", err)
		}

		execution, err := repo.ScheduleNextExecution(
			ctx,
			ScheduleNextExecutionInput{
				Now:           now,
				AckDeadlineAt: now.Add(time.Second),
				ActorID:       "scheduler-test",
			},
		)
		if err != nil {
			t.Fatalf("ScheduleNextExecution() error = %v", err)
		}

		return execution
	}

	markRunning := func(
		t *testing.T,
		execution *ScheduledExecution,
		workerID string,
		startedAt time.Time,
	) MarkExecutionRunningInput {
		t.Helper()

		input := MarkExecutionRunningInput{
			ExecutionID:  execution.ID,
			AttemptID:    execution.Attempt.ID,
			FencingToken: execution.Attempt.FencingToken,
			WorkerID:     workerID,
			StartedAt:    startedAt,
			DeadlineAt:   startedAt.Add(30 * time.Second),
			ActorID:      "scheduler-test",
		}

		if err := repo.MarkExecutionRunning(ctx, input); err != nil {
			t.Fatalf("MarkExecutionRunning() error = %v", err)
		}

		return input
	}

	t.Run("marks scheduled execution and attempt running", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		execution := scheduleExecution(t, now)
		input := markRunning(t, execution, "worker-running", now)

		var executionStatus string
		var executionStartedAt *time.Time
		if err := pool.QueryRow(ctx, `
SELECT status, started_at
FROM executions
WHERE id = $1
`, execution.ID).Scan(&executionStatus, &executionStartedAt); err != nil {
			t.Fatalf("query running execution: %v", err)
		}
		if executionStatus != string(StatusRunning) {
			t.Fatalf("execution status = %q, want %q", executionStatus, StatusRunning)
		}
		if executionStartedAt == nil || !executionStartedAt.Equal(input.StartedAt) {
			t.Fatalf("execution started_at = %v, want %v", executionStartedAt, input.StartedAt)
		}

		var attemptStatus string
		var workerID string
		var attemptStartedAt *time.Time
		var deadlineAt *time.Time
		if err := pool.QueryRow(ctx, `
SELECT status, worker_id, started_at, deadline_at
FROM execution_attempts
WHERE id = $1
`, execution.Attempt.ID).Scan(
			&attemptStatus,
			&workerID,
			&attemptStartedAt,
			&deadlineAt,
		); err != nil {
			t.Fatalf("query running attempt: %v", err)
		}
		if attemptStatus != string(AttemptStatusRunning) {
			t.Fatalf("attempt status = %q, want %q", attemptStatus, AttemptStatusRunning)
		}
		if workerID != input.WorkerID {
			t.Fatalf("attempt worker_id = %q, want %q", workerID, input.WorkerID)
		}
		if attemptStartedAt == nil || !attemptStartedAt.Equal(input.StartedAt) {
			t.Fatalf("attempt started_at = %v, want %v", attemptStartedAt, input.StartedAt)
		}
		if deadlineAt == nil || !deadlineAt.Equal(input.DeadlineAt) {
			t.Fatalf("attempt deadline_at = %v, want %v", deadlineAt, input.DeadlineAt)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND event_type IN ('execution_started', 'attempt_started')
  AND from_status = 'scheduled'
  AND to_status = 'running'
  AND actor_type = 'scheduler'
  AND actor_id = $2
`, execution.ID, input.ActorID); count != 2 {
			t.Fatalf("running event count = %d, want 2", count)
		}
	})

	t.Run("stale fencing token cannot mark execution running", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		execution := scheduleExecution(t, now)
		input := MarkExecutionRunningInput{
			ExecutionID:  execution.ID,
			AttemptID:    execution.Attempt.ID,
			FencingToken: execution.Attempt.FencingToken + 1,
			WorkerID:     "worker-stale-mark",
			StartedAt:    now,
			DeadlineAt:   now.Add(30 * time.Second),
			ActorID:      "scheduler-test",
		}

		err := repo.MarkExecutionRunning(ctx, input)
		if !errors.Is(err, ErrAttemptStateConflict) {
			t.Fatalf("error = %v, want ErrAttemptStateConflict", err)
		}

		var executionStatus string
		if err := pool.QueryRow(ctx, `
SELECT status FROM executions WHERE id = $1
`, execution.ID).Scan(&executionStatus); err != nil {
			t.Fatalf("query execution after stale mark: %v", err)
		}
		if executionStatus != string(StatusScheduled) {
			t.Fatalf("execution status = %q, want %q", executionStatus, StatusScheduled)
		}

		var attemptStatus string
		var workerID *string
		if err := pool.QueryRow(ctx, `
SELECT status, worker_id
FROM execution_attempts
WHERE id = $1
`, execution.Attempt.ID).Scan(&attemptStatus, &workerID); err != nil {
			t.Fatalf("query attempt after stale mark: %v", err)
		}
		if attemptStatus != string(AttemptStatusScheduled) {
			t.Fatalf("attempt status = %q, want %q", attemptStatus, AttemptStatusScheduled)
		}
		if workerID != nil {
			t.Fatalf("attempt worker_id = %v, want NULL", workerID)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND event_type IN ('execution_started', 'attempt_started')
`, execution.ID); count != 0 {
			t.Fatalf("running event count = %d, want 0", count)
		}
	})

	terminalCases := []struct {
		name          string
		status        Status
		attemptStatus AttemptStatus
		output        []byte
		errorMessage  string
	}{
		{
			name:          "success",
			status:        StatusSuccess,
			attemptStatus: AttemptStatusSuccess,
			output:        []byte(`{"result":"ok"}`),
		},
		{
			name:          "cancelled",
			status:        StatusCancelled,
			attemptStatus: AttemptStatusCancelled,
			errorMessage:  "execution cancelled",
		},
		{
			name:          "permanent failure",
			status:        StatusFailed,
			attemptStatus: AttemptStatusFailed,
			errorMessage:  "invalid task payload",
		},
	}

	for _, testCase := range terminalCases {
		t.Run("completes execution as "+testCase.name, func(t *testing.T) {
			reset(t)

			now := time.Now().UTC().Truncate(time.Microsecond)
			execution := scheduleExecution(t, now)
			runningInput := markRunning(
				t,
				execution,
				"worker-"+testCase.name,
				now,
			)
			finishedAt := now.Add(2 * time.Second)

			input := FinalizeExecutionAttemptInput{
				ExecutionID:  execution.ID,
				AttemptID:    execution.Attempt.ID,
				FencingToken: execution.Attempt.FencingToken,
				Status:       testCase.status,
				Output:       testCase.output,
				ErrorMessage: testCase.errorMessage,
				FinishedAt:   finishedAt,
				WorkerID:     runningInput.WorkerID,
			}

			result, err := repo.FinalizeExecutionAttempt(ctx, input)
			if err != nil {
				t.Fatalf("FinalizeExecutionAttempt() error = %v", err)
			}
			if result == nil {
				t.Fatal("FinalizeExecutionAttempt() result is nil")
			}
			if result.ExecutionID != execution.ID ||
				result.AttemptID != execution.Attempt.ID ||
				result.AttemptNo != execution.Attempt.Number ||
				result.AttemptStatus != testCase.attemptStatus ||
				result.ExecutionStatus != testCase.status ||
				result.WillRetry ||
				result.NextDispatchAt != nil {
				t.Fatalf("unexpected finalization result: %+v", result)
			}

			var executionStatus string
			var executionFinishedAt *time.Time
			if err := pool.QueryRow(ctx, `
SELECT status, finished_at
FROM executions
WHERE id = $1
`, execution.ID).Scan(&executionStatus, &executionFinishedAt); err != nil {
				t.Fatalf("query completed execution: %v", err)
			}
			if executionStatus != string(testCase.status) {
				t.Fatalf("execution status = %q, want %q", executionStatus, testCase.status)
			}
			if executionFinishedAt == nil || !executionFinishedAt.Equal(finishedAt) {
				t.Fatalf("execution finished_at = %v, want %v", executionFinishedAt, finishedAt)
			}

			var attemptStatus string
			var output []byte
			var errorMessage *string
			var attemptFinishedAt *time.Time
			if err := pool.QueryRow(ctx, `
SELECT status, output, error_message, finished_at
FROM execution_attempts
WHERE id = $1
`, execution.Attempt.ID).Scan(
				&attemptStatus,
				&output,
				&errorMessage,
				&attemptFinishedAt,
			); err != nil {
				t.Fatalf("query completed attempt: %v", err)
			}
			if attemptStatus != string(testCase.attemptStatus) {
				t.Fatalf("attempt status = %q, want %q", attemptStatus, testCase.attemptStatus)
			}
			if string(output) != string(testCase.output) {
				t.Fatalf("attempt output = %q, want %q", output, testCase.output)
			}
			if testCase.errorMessage == "" {
				if errorMessage != nil {
					t.Fatalf("attempt error_message = %q, want NULL", *errorMessage)
				}
			} else if errorMessage == nil || *errorMessage != testCase.errorMessage {
				t.Fatalf("attempt error_message = %v, want %q", errorMessage, testCase.errorMessage)
			}
			if attemptFinishedAt == nil || !attemptFinishedAt.Equal(finishedAt) {
				t.Fatalf("attempt finished_at = %v, want %v", attemptFinishedAt, finishedAt)
			}

			if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND entity_type = 'execution'
  AND event_type = 'execution_finished'
  AND from_status = 'running'
  AND to_status = $2
  AND actor_type = 'worker'
  AND actor_id = $3
`, execution.ID, string(testCase.status), input.WorkerID); count != 1 {
				t.Fatalf("execution finished event count = %d, want 1", count)
			}

			if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND attempt_id = $2
  AND entity_type = 'attempt'
  AND event_type = 'attempt_finished'
  AND from_status = 'running'
  AND to_status = $3
  AND actor_type = 'worker'
  AND actor_id = $4
`, execution.ID, execution.Attempt.ID, string(testCase.attemptStatus), input.WorkerID); count != 1 {
				t.Fatalf("attempt finished event count = %d, want 1", count)
			}
		})
	}

	retryCases := []struct {
		name          string
		status        Status
		attemptStatus AttemptStatus
		errorMessage  string
	}{
		{
			name:          "failed",
			status:        StatusFailed,
			attemptStatus: AttemptStatusFailed,
			errorMessage:  "executor failed",
		},
		{
			name:          "timeout",
			status:        StatusTimeout,
			attemptStatus: AttemptStatusTimeout,
			errorMessage:  "context deadline exceeded",
		},
	}

	for _, testCase := range retryCases {
		t.Run("schedules retry after "+testCase.name, func(t *testing.T) {
			reset(t)

			now := time.Now().UTC().Truncate(time.Microsecond)
			execution := scheduleExecution(t, now)
			runningInput := markRunning(
				t,
				execution,
				"worker-retry-"+testCase.name,
				now,
			)
			finishedAt := now.Add(2 * time.Second)
			wantNextDispatchAt := finishedAt.Add(9 * time.Second)

			result, err := repo.FinalizeExecutionAttempt(
				ctx,
				FinalizeExecutionAttemptInput{
					ExecutionID:  execution.ID,
					AttemptID:    execution.Attempt.ID,
					FencingToken: execution.Attempt.FencingToken,
					Status:       testCase.status,
					Retryable:    true,
					ErrorMessage: testCase.errorMessage,
					FinishedAt:   finishedAt,
					WorkerID:     runningInput.WorkerID,
				},
			)
			if err != nil {
				t.Fatalf("FinalizeExecutionAttempt() error = %v", err)
			}
			if result == nil ||
				result.ExecutionID != execution.ID ||
				result.AttemptID != execution.Attempt.ID ||
				result.AttemptNo != 1 ||
				result.AttemptStatus != testCase.attemptStatus ||
				result.ExecutionStatus != StatusPending ||
				!result.WillRetry ||
				result.NextDispatchAt == nil ||
				!result.NextDispatchAt.Equal(wantNextDispatchAt) {
				t.Fatalf("unexpected retry finalization result: %+v", result)
			}

			var executionStatus string
			var nextDispatchAt time.Time
			var executionFinishedAt *time.Time
			if err := pool.QueryRow(ctx, `
SELECT status, next_dispatch_at, finished_at
FROM executions
WHERE id = $1
`, execution.ID).Scan(
				&executionStatus,
				&nextDispatchAt,
				&executionFinishedAt,
			); err != nil {
				t.Fatalf("query retryable execution: %v", err)
			}
			if executionStatus != string(StatusPending) {
				t.Fatalf("execution status = %q, want pending", executionStatus)
			}
			if !nextDispatchAt.Equal(wantNextDispatchAt) {
				t.Fatalf(
					"execution next_dispatch_at = %v, want %v",
					nextDispatchAt,
					wantNextDispatchAt,
				)
			}
			if executionFinishedAt != nil {
				t.Fatalf("execution finished_at = %v, want NULL", executionFinishedAt)
			}

			var attemptStatus string
			var errorMessage *string
			var attemptFinishedAt *time.Time
			if err := pool.QueryRow(ctx, `
SELECT status, error_message, finished_at
FROM execution_attempts
WHERE id = $1
`, execution.Attempt.ID).Scan(
				&attemptStatus,
				&errorMessage,
				&attemptFinishedAt,
			); err != nil {
				t.Fatalf("query retryable attempt: %v", err)
			}
			if attemptStatus != string(testCase.attemptStatus) {
				t.Fatalf(
					"attempt status = %q, want %q",
					attemptStatus,
					testCase.attemptStatus,
				)
			}
			if errorMessage == nil || *errorMessage != testCase.errorMessage {
				t.Fatalf(
					"attempt error_message = %v, want %q",
					errorMessage,
					testCase.errorMessage,
				)
			}
			if attemptFinishedAt == nil || !attemptFinishedAt.Equal(finishedAt) {
				t.Fatalf("attempt finished_at = %v, want %v", attemptFinishedAt, finishedAt)
			}

			if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND entity_type = 'execution'
  AND event_type = 'execution_retry_scheduled'
  AND from_status = 'running'
  AND to_status = 'pending'
  AND actor_type = 'worker'
  AND actor_id = $2
`, execution.ID, runningInput.WorkerID); count != 1 {
				t.Fatalf("execution retry event count = %d, want 1", count)
			}
			if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND attempt_id = $2
  AND entity_type = 'attempt'
  AND event_type = 'attempt_finished'
  AND from_status = 'running'
  AND to_status = $3
  AND actor_type = 'worker'
  AND actor_id = $4
`, execution.ID, execution.Attempt.ID, string(testCase.attemptStatus), runningInput.WorkerID); count != 1 {
				t.Fatalf("attempt finished event count = %d, want 1", count)
			}

			_, err = repo.ScheduleNextExecution(
				ctx,
				ScheduleNextExecutionInput{
					Now:           wantNextDispatchAt.Add(-time.Microsecond),
					AckDeadlineAt: wantNextDispatchAt.Add(time.Second),
					ActorID:       "scheduler-test",
				},
			)
			if !errors.Is(err, ErrNoPendingExecution) {
				t.Fatalf("schedule before backoff error = %v, want ErrNoPendingExecution", err)
			}

			retry, err := repo.ScheduleNextExecution(
				ctx,
				ScheduleNextExecutionInput{
					Now:           wantNextDispatchAt,
					AckDeadlineAt: wantNextDispatchAt.Add(time.Second),
					ActorID:       "scheduler-test",
				},
			)
			if err != nil {
				t.Fatalf("ScheduleNextExecution() retry error = %v", err)
			}
			if retry.ID != execution.ID || retry.Attempt.Number != 2 {
				t.Fatalf("unexpected retry attempt: %+v", retry)
			}
		})
	}

	for _, testCase := range retryCases {
		t.Run("finishes after retry budget is exhausted as "+testCase.name, func(t *testing.T) {
			reset(t)

			now := time.Now().UTC().Truncate(time.Microsecond)
			execution := scheduleExecution(t, now)
			if _, err := pool.Exec(ctx, `
UPDATE executions
SET max_attempts = 1
WHERE id = $1
`, execution.ID); err != nil {
				t.Fatalf("set exhausted retry budget: %v", err)
			}

			runningInput := markRunning(
				t,
				execution,
				"worker-exhausted-"+testCase.name,
				now,
			)
			finishedAt := now.Add(2 * time.Second)

			result, err := repo.FinalizeExecutionAttempt(
				ctx,
				FinalizeExecutionAttemptInput{
					ExecutionID:  execution.ID,
					AttemptID:    execution.Attempt.ID,
					FencingToken: execution.Attempt.FencingToken,
					Status:       testCase.status,
					Retryable:    true,
					ErrorMessage: testCase.errorMessage,
					FinishedAt:   finishedAt,
					WorkerID:     runningInput.WorkerID,
				},
			)
			if err != nil {
				t.Fatalf("FinalizeExecutionAttempt() error = %v", err)
			}
			if result == nil ||
				result.ExecutionStatus != testCase.status ||
				result.AttemptStatus != testCase.attemptStatus ||
				result.WillRetry ||
				result.NextDispatchAt != nil {
				t.Fatalf("unexpected exhausted finalization result: %+v", result)
			}

			var executionStatus string
			var executionFinishedAt *time.Time
			if err := pool.QueryRow(ctx, `
SELECT status, finished_at
FROM executions
WHERE id = $1
`, execution.ID).Scan(&executionStatus, &executionFinishedAt); err != nil {
				t.Fatalf("query exhausted execution: %v", err)
			}
			if executionStatus != string(testCase.status) {
				t.Fatalf(
					"execution status = %q, want %q",
					executionStatus,
					testCase.status,
				)
			}
			if executionFinishedAt == nil || !executionFinishedAt.Equal(finishedAt) {
				t.Fatalf("execution finished_at = %v, want %v", executionFinishedAt, finishedAt)
			}

			if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND entity_type = 'execution'
  AND event_type = 'execution_finished'
  AND from_status = 'running'
  AND to_status = $2
  AND actor_type = 'worker'
  AND actor_id = $3
`, execution.ID, string(testCase.status), runningInput.WorkerID); count != 1 {
				t.Fatalf("execution finished event count = %d, want 1", count)
			}
		})
	}

	t.Run("stale fencing token cannot complete execution", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		execution := scheduleExecution(t, now)
		runningInput := markRunning(t, execution, "worker-stale-result", now)

		_, err := repo.FinalizeExecutionAttempt(ctx, FinalizeExecutionAttemptInput{
			ExecutionID:  execution.ID,
			AttemptID:    execution.Attempt.ID,
			FencingToken: execution.Attempt.FencingToken + 1,
			Status:       StatusSuccess,
			Output:       []byte("stale output"),
			FinishedAt:   now.Add(time.Second),
			WorkerID:     runningInput.WorkerID,
		})
		if !errors.Is(err, ErrAttemptStateConflict) {
			t.Fatalf("error = %v, want ErrAttemptStateConflict", err)
		}

		assertExecutionAndAttemptRunning(
			t,
			ctx,
			pool,
			execution.ID,
			execution.Attempt.ID,
		)
		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND event_type IN ('execution_finished', 'attempt_finished')
`, execution.ID); count != 0 {
			t.Fatalf("finished event count = %d, want 0", count)
		}
	})

	t.Run("invalid terminal status is rejected", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		execution := scheduleExecution(t, now)
		runningInput := markRunning(t, execution, "worker-invalid-status", now)

		_, err := repo.FinalizeExecutionAttempt(ctx, FinalizeExecutionAttemptInput{
			ExecutionID:  execution.ID,
			AttemptID:    execution.Attempt.ID,
			FencingToken: execution.Attempt.FencingToken,
			Status:       StatusRunning,
			FinishedAt:   now.Add(time.Second),
			WorkerID:     runningInput.WorkerID,
		})
		if !errors.Is(err, ErrInvalidTerminalStatus) {
			t.Fatalf("error = %v, want ErrInvalidTerminalStatus", err)
		}

		assertExecutionAndAttemptRunning(
			t,
			ctx,
			pool,
			execution.ID,
			execution.Attempt.ID,
		)
	})

	t.Run("duplicate result cannot overwrite terminal state", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		execution := scheduleExecution(t, now)
		runningInput := markRunning(t, execution, "worker-duplicate-result", now)
		input := FinalizeExecutionAttemptInput{
			ExecutionID:  execution.ID,
			AttemptID:    execution.Attempt.ID,
			FencingToken: execution.Attempt.FencingToken,
			Status:       StatusSuccess,
			Output:       []byte("first result"),
			FinishedAt:   now.Add(time.Second),
			WorkerID:     runningInput.WorkerID,
		}

		if _, err := repo.FinalizeExecutionAttempt(ctx, input); err != nil {
			t.Fatalf("first FinalizeExecutionAttempt() error = %v", err)
		}

		input.Output = []byte("second result")
		input.FinishedAt = input.FinishedAt.Add(time.Second)
		_, err := repo.FinalizeExecutionAttempt(ctx, input)
		if !errors.Is(err, ErrAttemptStateConflict) {
			t.Fatalf("second error = %v, want ErrAttemptStateConflict", err)
		}

		var output []byte
		if err := pool.QueryRow(ctx, `
SELECT output
FROM execution_attempts
WHERE id = $1
`, execution.Attempt.ID).Scan(&output); err != nil {
			t.Fatalf("query attempt output after duplicate result: %v", err)
		}
		if string(output) != "first result" {
			t.Fatalf("attempt output = %q, want first result", output)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND event_type IN ('execution_finished', 'attempt_finished')
`, execution.ID); count != 2 {
			t.Fatalf("finished event count = %d, want 2", count)
		}
	})

	t.Run("execution conflict rolls back attempt completion", func(t *testing.T) {
		reset(t)

		now := time.Now().UTC().Truncate(time.Microsecond)
		execution := scheduleExecution(t, now)
		runningInput := markRunning(t, execution, "worker-rollback", now)
		conflictFinishedAt := now.Add(500 * time.Millisecond)

		_, err := pool.Exec(ctx, `
UPDATE executions
SET status = 'failed', finished_at = $2, updated_at = $2
WHERE id = $1
`, execution.ID, conflictFinishedAt)
		if err != nil {
			t.Fatalf("seed execution conflict: %v", err)
		}

		_, err = repo.FinalizeExecutionAttempt(ctx, FinalizeExecutionAttemptInput{
			ExecutionID:  execution.ID,
			AttemptID:    execution.Attempt.ID,
			FencingToken: execution.Attempt.FencingToken,
			Status:       StatusSuccess,
			Output:       []byte("must be rolled back"),
			FinishedAt:   now.Add(time.Second),
			WorkerID:     runningInput.WorkerID,
		})
		if !errors.Is(err, ErrExecutionStateConflict) {
			t.Fatalf("error = %v, want ErrExecutionStateConflict", err)
		}

		var attemptStatus string
		var output []byte
		var attemptFinishedAt *time.Time
		if err := pool.QueryRow(ctx, `
SELECT status, output, finished_at
FROM execution_attempts
WHERE id = $1
`, execution.Attempt.ID).Scan(
			&attemptStatus,
			&output,
			&attemptFinishedAt,
		); err != nil {
			t.Fatalf("query attempt after execution conflict: %v", err)
		}
		if attemptStatus != string(AttemptStatusRunning) {
			t.Fatalf("attempt status = %q, want %q", attemptStatus, AttemptStatusRunning)
		}
		if output != nil {
			t.Fatalf("attempt output = %q, want NULL after rollback", output)
		}
		if attemptFinishedAt != nil {
			t.Fatalf("attempt finished_at = %v, want NULL after rollback", attemptFinishedAt)
		}

		if count := queryCount(t, ctx, pool, `
SELECT count(*)
FROM execution_events
WHERE execution_id = $1
  AND event_type IN ('execution_finished', 'attempt_finished')
`, execution.ID); count != 0 {
			t.Fatalf("finished event count = %d, want 0 after rollback", count)
		}
	})

	t.Run("invalid transition input is rejected", func(t *testing.T) {
		if err := repo.MarkExecutionRunning(
			ctx,
			MarkExecutionRunningInput{},
		); !errors.Is(err, ErrInvalidTransitionInput) {
			t.Fatalf("MarkExecutionRunning() error = %v, want ErrInvalidTransitionInput", err)
		}

		if _, err := repo.FinalizeExecutionAttempt(
			ctx,
			FinalizeExecutionAttemptInput{},
		); !errors.Is(err, ErrInvalidTransitionInput) {
			t.Fatalf("FinalizeExecutionAttempt() error = %v, want ErrInvalidTransitionInput", err)
		}

		if _, err := repo.FinalizeExecutionAttempt(
			ctx,
			FinalizeExecutionAttemptInput{
				ExecutionID:  "execution-invalid-retryable",
				AttemptID:    "attempt-invalid-retryable",
				FencingToken: 1,
				Status:       StatusSuccess,
				Retryable:    true,
				FinishedAt:   time.Now().UTC(),
				WorkerID:     "worker-invalid-retryable",
			},
		); !errors.Is(err, ErrInvalidTransitionInput) {
			t.Fatalf(
				"retryable success error = %v, want ErrInvalidTransitionInput",
				err,
			)
		}
	})
}

func assertExecutionAndAttemptRunning(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	executionID string,
	attemptID string,
) {
	t.Helper()

	var executionStatus string
	var executionFinishedAt *time.Time
	if err := pool.QueryRow(ctx, `
SELECT status, finished_at
FROM executions
WHERE id = $1
`, executionID).Scan(&executionStatus, &executionFinishedAt); err != nil {
		t.Fatalf("query running execution: %v", err)
	}
	if executionStatus != string(StatusRunning) {
		t.Fatalf("execution status = %q, want %q", executionStatus, StatusRunning)
	}
	if executionFinishedAt != nil {
		t.Fatalf("execution finished_at = %v, want NULL", executionFinishedAt)
	}

	var attemptStatus string
	var output []byte
	var errorMessage *string
	var attemptFinishedAt *time.Time
	if err := pool.QueryRow(ctx, `
SELECT status, output, error_message, finished_at
FROM execution_attempts
WHERE id = $1
`, attemptID).Scan(
		&attemptStatus,
		&output,
		&errorMessage,
		&attemptFinishedAt,
	); err != nil {
		t.Fatalf("query running attempt: %v", err)
	}
	if attemptStatus != string(AttemptStatusRunning) {
		t.Fatalf("attempt status = %q, want %q", attemptStatus, AttemptStatusRunning)
	}
	if output != nil {
		t.Fatalf("attempt output = %q, want NULL", output)
	}
	if errorMessage != nil {
		t.Fatalf("attempt error_message = %q, want NULL", *errorMessage)
	}
	if attemptFinishedAt != nil {
		t.Fatalf("attempt finished_at = %v, want NULL", attemptFinishedAt)
	}
}

func assertScheduledAttempt(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	execution *ScheduledExecution,
) {
	t.Helper()

	var executionID string
	var attemptNumber int
	var status string
	var fencingToken int64
	var deadlineAt *time.Time

	err := pool.QueryRow(ctx, `
SELECT
	execution_id,
	attempt_no,
	status,
	fencing_token,
	deadline_at
FROM execution_attempts
WHERE id = $1
`, execution.Attempt.ID).Scan(
		&executionID,
		&attemptNumber,
		&status,
		&fencingToken,
		&deadlineAt,
	)
	if err != nil {
		t.Fatalf("query scheduled attempt: %v", err)
	}

	if executionID != execution.ID {
		t.Fatalf(
			"attempt execution_id = %q, want %q",
			executionID,
			execution.ID,
		)
	}
	if attemptNumber != execution.Attempt.Number {
		t.Fatalf(
			"database attempt number = %d, want %d",
			attemptNumber,
			execution.Attempt.Number,
		)
	}
	if status != string(execution.Attempt.Status) {
		t.Fatalf(
			"database attempt status = %q, want %q",
			status,
			execution.Attempt.Status,
		)
	}
	if fencingToken != execution.Attempt.FencingToken {
		t.Fatalf(
			"database fencing token = %d, want %d",
			fencingToken,
			execution.Attempt.FencingToken,
		)
	}
	if deadlineAt != nil {
		t.Fatalf("deadline_at = %v, want NULL before Worker ACK", deadlineAt)
	}
}

func startTestPostgres(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()

	container, err := tcpostgres.Run(
		ctx,
		"postgres:18-alpine",
		tcpostgres.WithDatabase("renice_scheduler_test"),
		tcpostgres.WithUsername("renice"),
		tcpostgres.WithPassword("renice_test_password"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatalf("start PostgreSQL container: %v", err)
	}

	// t.Cleanup 在测试结束时自动执行，即使中途调用了 t.Fatal。
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			t.Errorf("terminate PostgreSQL container: %v", err)
		}
	})

	databaseURL, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("get PostgreSQL connection string: %v", err)
	}

	runTestMigrations(t, databaseURL)

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("create PostgreSQL pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping PostgreSQL: %v", err)
	}

	return pool
}

func runTestMigrations(t *testing.T, databaseURL string) {
	t.Helper()

	sourceDriver, err := iofs.New(migrations.FS, ".")
	if err != nil {
		t.Fatalf("create migration source: %v", err)
	}

	migrator, err := migrate.NewWithSourceInstance(
		"iofs",
		sourceDriver,
		databaseURL,
	)
	if err != nil {
		_ = sourceDriver.Close()
		t.Fatalf("create migrator: %v", err)
	}

	defer func() {
		sourceErr, databaseErr := migrator.Close()
		if sourceErr != nil {
			t.Errorf("close migration source: %v", sourceErr)
		}
		if databaseErr != nil {
			t.Errorf("close migration database: %v", databaseErr)
		}
	}()

	if err := migrator.Up(); err != nil &&
		!errors.Is(err, migrate.ErrNoChange) {
		t.Fatalf("run migrations: %v", err)
	}
}

func insertTestTask(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	enabled bool,
	archived bool,
) string {
	t.Helper()

	taskID := uuid.NewString()

	var archivedAt any
	if archived {
		archivedAt = time.Now().UTC()
	}

	_, err := pool.Exec(ctx, `
INSERT INTO tasks (
	id, name, task_type, payload,
	timeout_seconds, max_attempts, retry_backoff_seconds,
	enabled, archived_at
) VALUES (
	$1, $2, 'http', $3::jsonb,
	17, 4, 9,
	$4, $5
)
`,
		taskID,
		"integration-task-"+taskID,
		`{"url":"https://example.com/jobs"}`,
		enabled,
		archivedAt,
	)
	if err != nil {
		t.Fatalf("insert test task: %v", err)
	}

	return taskID
}

func newManualExecutionInput(
	taskID string,
	idempotencyKey string,
) CreateManualExecutionInput {
	return CreateManualExecutionInput{
		TaskID:         taskID,
		IdempotencyKey: idempotencyKey,
		ScheduledAt:    time.Now().UTC().Truncate(time.Microsecond),
		ActorID:        "integration-test",
	}
}

func assertExecutionSnapshot(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	executionID string,
) {
	t.Helper()

	var taskType string
	var payload map[string]any
	var timeoutSeconds int32
	var maxAttempts int16
	var retryBackoffSeconds int32
	var triggerType string

	err := pool.QueryRow(ctx, `
SELECT
	task_type,
	task_payload,
	timeout_seconds,
	max_attempts,
	retry_backoff_seconds,
	trigger_type
FROM executions
WHERE id = $1
`, executionID).Scan(
		&taskType,
		&payload,
		&timeoutSeconds,
		&maxAttempts,
		&retryBackoffSeconds,
		&triggerType,
	)
	if err != nil {
		t.Fatalf("query execution snapshot: %v", err)
	}

	if taskType != "http" {
		t.Fatalf("taskType = %q, want http", taskType)
	}
	if payload["url"] != "https://example.com/jobs" {
		t.Fatalf("payload url = %v", payload["url"])
	}
	if timeoutSeconds != 17 ||
		maxAttempts != 4 ||
		retryBackoffSeconds != 9 {
		t.Fatalf(
			"snapshot config = (%d, %d, %d), want (17, 4, 9)",
			timeoutSeconds,
			maxAttempts,
			retryBackoffSeconds,
		)
	}
	if triggerType != "manual" {
		t.Fatalf("triggerType = %q, want manual", triggerType)
	}
}

func queryCount(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	query string,
	args ...any,
) int64 {
	t.Helper()

	var count int64
	if err := pool.QueryRow(ctx, query, args...).Scan(&count); err != nil {
		t.Fatalf("query count: %v", err)
	}

	return count
}
