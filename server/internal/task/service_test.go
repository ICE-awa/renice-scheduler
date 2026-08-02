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
	createTaskInput         CreateTaskInput
	createTaskResult        *TaskRecord
	createTaskErr           error
	createOnceScheduleInput CreateOnceScheduleInput
	createCronScheduleInput CreateCronScheduleInput
	createScheduleResult    *ScheduleRecord
	createScheduleErr       error
	createExecutionInput    CreateManualExecutionInput
	createExecutionResult   *ExecutionRecord
	createExecutionErr      error
	executionID             string
	executionDetail         *ExecutionDetail
	executionDetailErr      error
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

func (r *fakeControlRepository) CreateOnceSchedule(
	_ context.Context,
	input CreateOnceScheduleInput,
) (*ScheduleRecord, error) {
	r.createOnceScheduleInput = input
	return r.createScheduleResult, r.createScheduleErr
}

func (r *fakeControlRepository) CreateCronSchedule(
	_ context.Context,
	input CreateCronScheduleInput,
) (*ScheduleRecord, error) {
	r.createCronScheduleInput = input
	return r.createScheduleResult, r.createScheduleErr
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

func TestServiceCreateScheduleNormalizesOnceSchedule(t *testing.T) {
	now := time.Date(2026, time.July, 30, 10, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	runAt := now.Add(time.Hour)
	taskID := uuid.NewString()
	repo := &fakeControlRepository{
		createScheduleResult: &ScheduleRecord{ID: uuid.NewString()},
	}
	service := NewService(repo)
	service.now = func() time.Time { return now }

	record, err := service.CreateSchedule(context.Background(), CreateScheduleCommand{
		TaskID:       taskID,
		ScheduleType: " ONCE ",
		RunAt:        &runAt,
	})
	if err != nil {
		t.Fatalf("CreateSchedule() error = %v", err)
	}
	if record != repo.createScheduleResult {
		t.Fatal("CreateSchedule() did not return repository result")
	}
	if repo.createOnceScheduleInput.TaskID != taskID {
		t.Fatalf("TaskID = %q, want %q", repo.createOnceScheduleInput.TaskID, taskID)
	}
	if !repo.createOnceScheduleInput.RunAt.Equal(runAt.UTC()) ||
		repo.createOnceScheduleInput.RunAt.Location() != time.UTC {
		t.Fatalf("RunAt = %v, want UTC %v", repo.createOnceScheduleInput.RunAt, runAt.UTC())
	}
}

func TestServiceCreateScheduleNormalizesCronSchedule(t *testing.T) {
	now := time.Date(2026, time.July, 30, 8, 30, 0, 0, time.FixedZone("CST", 8*60*60))
	taskID := uuid.NewString()
	repo := &fakeControlRepository{
		createScheduleResult: &ScheduleRecord{ID: uuid.NewString()},
	}
	service := NewService(repo)
	service.now = func() time.Time { return now }

	record, err := service.CreateSchedule(context.Background(), CreateScheduleCommand{
		TaskID:         taskID,
		ScheduleType:   " CRON ",
		CronExpression: "  0   9  * * *  ",
	})
	if err != nil {
		t.Fatalf("CreateSchedule() error = %v", err)
	}
	if record != repo.createScheduleResult {
		t.Fatal("CreateSchedule() did not return repository result")
	}

	input := repo.createCronScheduleInput
	if input.TaskID != taskID || input.CronExpression != "0 9 * * *" {
		t.Fatalf("cron schedule input = %#v", input)
	}
	if input.Timezone != DefaultScheduleTimezone {
		t.Fatalf("Timezone = %q, want %q", input.Timezone, DefaultScheduleTimezone)
	}
	wantNext := time.Date(2026, time.July, 30, 1, 0, 0, 0, time.UTC)
	if !input.NextRunAt.Equal(wantNext) {
		t.Fatalf("NextRunAt = %v, want %v", input.NextRunAt, wantNext)
	}
}

func TestNextCronRunUsesConfiguredTimezone(t *testing.T) {
	after := time.Date(2026, time.July, 30, 0, 30, 0, 0, time.UTC)

	shanghai, err := nextCronRun("0 9 * * *", "Asia/Shanghai", after)
	if err != nil {
		t.Fatalf("nextCronRun(Asia/Shanghai) error = %v", err)
	}
	newYork, err := nextCronRun("0 9 * * *", "America/New_York", after)
	if err != nil {
		t.Fatalf("nextCronRun(America/New_York) error = %v", err)
	}

	wantShanghai := time.Date(2026, time.July, 30, 1, 0, 0, 0, time.UTC)
	wantNewYork := time.Date(2026, time.July, 30, 13, 0, 0, 0, time.UTC)
	if !shanghai.Equal(wantShanghai) || !newYork.Equal(wantNewYork) {
		t.Fatalf("next runs = Shanghai %v, New York %v", shanghai, newYork)
	}
}

func TestServiceCreateScheduleRejectsInvalidInput(t *testing.T) {
	now := time.Date(2026, time.July, 30, 2, 0, 0, 0, time.UTC)
	taskID := uuid.NewString()
	testCases := []struct {
		name    string
		command CreateScheduleCommand
	}{
		{
			name: "invalid task ID",
			command: CreateScheduleCommand{
				TaskID: "not-a-uuid", ScheduleType: ScheduleTypeOnce, RunAt: timePointer(now.Add(time.Hour)),
			},
		},
		{
			name: "unsupported schedule type",
			command: CreateScheduleCommand{
				TaskID: taskID, ScheduleType: "interval", RunAt: timePointer(now.Add(time.Hour)),
			},
		},
		{
			name: "past run time",
			command: CreateScheduleCommand{
				TaskID: taskID, ScheduleType: ScheduleTypeOnce, RunAt: timePointer(now),
			},
		},
		{
			name: "cron expression is mutually exclusive",
			command: CreateScheduleCommand{
				TaskID: taskID, ScheduleType: ScheduleTypeOnce,
				RunAt: timePointer(now.Add(time.Hour)), CronExpression: "0 9 * * *",
			},
		},
		{
			name: "timezone is not used by once schedule",
			command: CreateScheduleCommand{
				TaskID: taskID, ScheduleType: ScheduleTypeOnce,
				RunAt: timePointer(now.Add(time.Hour)), Timezone: "Asia/Shanghai",
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			repo := &fakeControlRepository{}
			service := NewService(repo)
			service.now = func() time.Time { return now }

			_, err := service.CreateSchedule(context.Background(), testCase.command)
			if !errors.Is(err, ErrInvalidControlInput) {
				t.Fatalf("CreateSchedule() error = %v, want ErrInvalidControlInput", err)
			}
			if repo.createOnceScheduleInput.TaskID != "" ||
				repo.createCronScheduleInput.TaskID != "" {
				t.Fatal("repository was called for invalid schedule")
			}
		})
	}
}

func TestServiceCreateScheduleRejectsInvalidCronInput(t *testing.T) {
	now := time.Date(2026, time.July, 30, 2, 0, 0, 0, time.UTC)
	taskID := uuid.NewString()
	testCases := []struct {
		name    string
		command CreateScheduleCommand
	}{
		{
			name:    "missing expression",
			command: CreateScheduleCommand{TaskID: taskID, ScheduleType: ScheduleTypeCron},
		},
		{
			name: "six fields are rejected",
			command: CreateScheduleCommand{
				TaskID: taskID, ScheduleType: ScheduleTypeCron,
				CronExpression: "0 */5 * * * *",
			},
		},
		{
			name: "descriptor is rejected",
			command: CreateScheduleCommand{
				TaskID: taskID, ScheduleType: ScheduleTypeCron,
				CronExpression: "@daily",
			},
		},
		{
			name: "invalid timezone",
			command: CreateScheduleCommand{
				TaskID: taskID, ScheduleType: ScheduleTypeCron,
				CronExpression: "0 9 * * *", Timezone: "Mars/Olympus",
			},
		},
		{
			name: "local timezone is environment dependent",
			command: CreateScheduleCommand{
				TaskID: taskID, ScheduleType: ScheduleTypeCron,
				CronExpression: "0 9 * * *", Timezone: "Local",
			},
		},
		{
			name: "run at is mutually exclusive",
			command: CreateScheduleCommand{
				TaskID: taskID, ScheduleType: ScheduleTypeCron,
				CronExpression: "0 9 * * *", RunAt: timePointer(now.Add(time.Hour)),
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			repo := &fakeControlRepository{}
			service := NewService(repo)
			service.now = func() time.Time { return now }

			_, err := service.CreateSchedule(context.Background(), testCase.command)
			if !errors.Is(err, ErrInvalidControlInput) {
				t.Fatalf("CreateSchedule() error = %v, want ErrInvalidControlInput", err)
			}
			if repo.createCronScheduleInput.TaskID != "" {
				t.Fatal("repository was called for invalid cron schedule")
			}
		})
	}
}

func timePointer(value time.Time) *time.Time {
	return &value
}
