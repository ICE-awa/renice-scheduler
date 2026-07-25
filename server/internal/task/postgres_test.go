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
