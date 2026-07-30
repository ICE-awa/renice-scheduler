package task

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

type fakeControlRepository struct {
	createTaskInput       CreateTaskInput
	createTaskResult      *TaskRecord
	createTaskErr         error
	createExecutionInput  CreateManualExecutionInput
	createExecutionResult *ExecutionRecord
	createExecutionErr    error
	executionID           string
	executionDetail       *ExecutionDetail
	executionDetailErr    error
}

func (r *fakeControlRepository) CreateTask(
	_ context.Context,
	input CreateTaskInput,
) (*TaskRecord, error) {
	r.createTaskInput = input
	return r.createTaskResult, r.createTaskErr
}

func (r *fakeControlRepository) CreateManualExecution(
	_ context.Context,
	input CreateManualExecutionInput,
) (*ExecutionRecord, error) {
	r.createExecutionInput = input
	return r.createExecutionResult, r.createExecutionErr
}

func (r *fakeControlRepository) GetExecutionDetail(
	_ context.Context,
	executionID string,
) (*ExecutionDetail, error) {
	r.executionID = executionID
	return r.executionDetail, r.executionDetailErr
}

func TestServiceCreateTaskAppliesDefaultsAndNormalizesPayload(t *testing.T) {
	repo := &fakeControlRepository{
		createTaskResult: &TaskRecord{ID: uuid.NewString()},
	}
	service := NewService(repo)

	record, err := service.CreateTask(context.Background(), CreateTaskCommand{
		Name:     "  health check  ",
		TaskType: "HTTP",
		Payload:  json.RawMessage(`{"url":" https://example.com/health ","method":"get"}`),
	})
	if err != nil {
		t.Fatalf("CreateTask() error = %v", err)
	}
	if record != repo.createTaskResult {
		t.Fatal("CreateTask() did not return repository result")
	}

	input := repo.createTaskInput
	if input.Name != "health check" || input.TaskType != "http" {
		t.Fatalf("normalized task = (%q, %q)", input.Name, input.TaskType)
	}
	if input.TimeoutSeconds != 30 || input.MaxAttempts != 3 || input.RetryBackoffSeconds != 5 || !input.Enabled {
		t.Fatalf("defaults = (%d, %d, %d, %v)", input.TimeoutSeconds, input.MaxAttempts, input.RetryBackoffSeconds, input.Enabled)
	}

	var payload map[string]any
	if err := json.Unmarshal(input.Payload, &payload); err != nil {
		t.Fatalf("json.Unmarshal(payload) error = %v", err)
	}
	if payload["url"] != "https://example.com/health" || payload["method"] != "GET" {
		t.Fatalf("normalized payload = %#v", payload)
	}
}

func TestServiceCreateTaskRejectsInvalidPayloadBeforeRepository(t *testing.T) {
	repo := &fakeControlRepository{}
	service := NewService(repo)

	_, err := service.CreateTask(context.Background(), CreateTaskCommand{
		Name:     "invalid",
		TaskType: "http",
		Payload:  json.RawMessage(`{"url":"file:///etc/passwd"}`),
	})
	if !errors.Is(err, ErrInvalidControlInput) {
		t.Fatalf("CreateTask() error = %v, want ErrInvalidControlInput", err)
	}
	if repo.createTaskInput.Name != "" {
		t.Fatal("repository was called for invalid task")
	}
}

func TestServiceTriggerManualExecutionUsesStableControlActor(t *testing.T) {
	now := time.Date(2026, time.July, 30, 10, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	taskID := uuid.NewString()
	repo := &fakeControlRepository{
		createExecutionResult: &ExecutionRecord{ID: uuid.NewString()},
	}
	service := NewService(repo)
	service.now = func() time.Time { return now }

	_, err := service.TriggerManualExecution(context.Background(), TriggerManualExecutionCommand{
		TaskID:         taskID,
		IdempotencyKey: " request-001 ",
	})
	if err != nil {
		t.Fatalf("TriggerManualExecution() error = %v", err)
	}

	input := repo.createExecutionInput
	if input.TaskID != taskID || input.IdempotencyKey != "request-001" {
		t.Fatalf("execution input = %#v", input)
	}
	if input.ActorID != controlAPIActorID {
		t.Fatalf("ActorID = %q", input.ActorID)
	}
	if !input.ScheduledAt.Equal(now.UTC()) || input.ScheduledAt.Location() != time.UTC {
		t.Fatalf("ScheduledAt = %v, want UTC %v", input.ScheduledAt, now.UTC())
	}
}
