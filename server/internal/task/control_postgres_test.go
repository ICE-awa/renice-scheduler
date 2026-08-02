//go:build integration

package task

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestTaskRepositoryControlAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	pool := startTestPostgres(t, ctx)
	repo := NewTaskRepository(pool)

	t.Run("creates task", func(t *testing.T) {
		record, err := repo.CreateTask(ctx, CreateTaskInput{
			Name: "health check", Description: "checks the public endpoint",
			TaskType:       "http",
			Payload:        []byte(`{"url":"https://example.com/health","method":"GET"}`),
			TimeoutSeconds: 30, MaxAttempts: 3, RetryBackoffSeconds: 5, Enabled: true,
		})
		if err != nil {
			t.Fatalf("CreateTask() error = %v", err)
		}
		if _, err := uuid.Parse(record.ID); err != nil {
			t.Fatalf("task ID = %q, want UUID", record.ID)
		}
		if record.Name != "health check" || !record.Enabled || !json.Valid(record.Payload) {
			t.Fatalf("task record = %#v", record)
		}
	})

	t.Run("returns attempts and events in timeline order", func(t *testing.T) {
		taskID := insertTestTask(t, ctx, pool, true, false)
		execution, err := repo.CreateManualExecution(ctx, newManualExecutionInput(taskID, uuid.NewString()))
		if err != nil {
			t.Fatalf("CreateManualExecution() error = %v", err)
		}

		now := time.Now().UTC().Truncate(time.Microsecond)
		secondAttemptID := uuid.NewString()
		firstAttemptID := uuid.NewString()

		// 故意先插入 attempt_no=2，验证 repository 不依赖物理插入顺序。
		_, err = pool.Exec(ctx, `
INSERT INTO execution_attempts (
	id, execution_id, attempt_no, status, finished_at
) VALUES
	($1, $3, 2, 'failed', $4),
	($2, $3, 1, 'failed', $4)
		`, secondAttemptID, firstAttemptID, execution.ID, now)
		if err != nil {
			t.Fatalf("insert attempts: %v", err)
		}

		_, err = pool.Exec(ctx, `
INSERT INTO execution_events (
	execution_id, entity_type, event_type, actor_type, created_at
) VALUES
	($1, 'execution', 'later_event', 'system', $3),
	($1, 'execution', 'earlier_event', 'system', $2)
		`, execution.ID, now.Add(time.Second), now.Add(2*time.Second))
		if err != nil {
			t.Fatalf("insert events: %v", err)
		}

		detail, err := repo.GetExecutionDetail(ctx, execution.ID)
		if err != nil {
			t.Fatalf("GetExecutionDetail() error = %v", err)
		}
		if len(detail.Attempts) != 2 || detail.Attempts[0].AttemptNo != 1 || detail.Attempts[1].AttemptNo != 2 {
			t.Fatalf("attempt order = %#v", detail.Attempts)
		}
		if len(detail.Events) != 3 || detail.Events[1].EventType != "earlier_event" || detail.Events[2].EventType != "later_event" {
			t.Fatalf("event order = %#v", detail.Events)
		}
	})

	t.Run("missing execution returns domain error", func(t *testing.T) {
		_, err := repo.GetExecutionDetail(ctx, uuid.NewString())
		if !errors.Is(err, ErrExecutionNotFound) {
			t.Fatalf("GetExecutionDetail() error = %v, want ErrExecutionNotFound", err)
		}
	})
}
