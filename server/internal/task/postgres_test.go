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
				Now:     now,
				ActorID: "scheduler-test",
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
			ScheduleNextExecutionInput{Now: now},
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
						Now:     now,
						ActorID: "concurrent-scheduler",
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
	id, execution_id, attempt_no, status
) VALUES (
	$1, $2, 1, 'scheduled'
)
`, uuid.NewString(), execution.ID)
		if err != nil {
			t.Fatalf("seed active execution attempt: %v", err)
		}

		_, err = repo.ScheduleNextExecution(
			ctx,
			ScheduleNextExecutionInput{
				Now:     now,
				ActorID: "rollback-test",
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
