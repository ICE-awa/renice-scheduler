package task

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ICE-awa/renice-scheduler/internal/httptask"
	"github.com/google/uuid"
)

const (
	defaultTimeoutSeconds      = 30
	defaultMaxAttempts         = 3
	defaultRetryBackoffSeconds = 5

	maxTaskNameBytes        = 200
	maxTaskDescriptionBytes = 2000
	maxIdempotencyKeyBytes  = 256

	controlAPIActorID = "admin-api"
)

var (
	ErrInvalidControlInput          = errors.New("invalid control input")
	ErrControlRepositoryUnavailable = errors.New("control repository unavailable")
)

type CreateTaskCommand struct {
	Name                string
	Description         string
	TaskType            string
	Payload             json.RawMessage
	TimeoutSeconds      *int
	MaxAttempts         *int
	RetryBackoffSeconds *int
	Enabled             *bool
}

type TriggerManualExecutionCommand struct {
	TaskID         string
	IdempotencyKey string
}

type CreateScheduleCommand struct {
	TaskID         string
	ScheduleType   string
	CronExpression string
	RunAt          *time.Time
	Timezone       string
}

// Service 负责控制面的业务校验和默认值，不感知 HTTP 或 PostgreSQL。
type Service struct {
	repo ControlRepository
	now  func() time.Time
}

func NewService(repo ControlRepository) *Service {
	return &Service{
		repo: repo,
		now:  time.Now,
	}
}

func (s *Service) CreateTask(
	ctx context.Context,
	command CreateTaskCommand,
) (*TaskRecord, error) {
	if s == nil || s.repo == nil {
		return nil, ErrControlRepositoryUnavailable
	}

	name := strings.TrimSpace(command.Name)
	if name == "" {
		return nil, invalidControlInput("task name is required")
	}
	if !utf8.ValidString(name) || len(name) > maxTaskNameBytes {
		return nil, invalidControlInput(
			fmt.Sprintf("task name must be valid UTF-8 and at most %d bytes", maxTaskNameBytes),
		)
	}

	description := strings.TrimSpace(command.Description)
	if !utf8.ValidString(description) || len(description) > maxTaskDescriptionBytes {
		return nil, invalidControlInput(
			fmt.Sprintf("task description must be valid UTF-8 and at most %d bytes", maxTaskDescriptionBytes),
		)
	}

	taskType := strings.ToLower(strings.TrimSpace(command.TaskType))
	if taskType != httptask.Type {
		return nil, invalidControlInput(
			fmt.Sprintf("unsupported task type %q", command.TaskType),
		)
	}

	payload, err := httptask.Decode(command.Payload)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidControlInput, err)
	}

	normalizedPayload, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to encode normalized task payload: %w", err)
	}

	timeoutSeconds := defaultTimeoutSeconds
	if command.TimeoutSeconds != nil {
		timeoutSeconds = *command.TimeoutSeconds
	}
	if timeoutSeconds < 1 || timeoutSeconds > 86400 {
		return nil, invalidControlInput("timeout_seconds must be between 1 and 86400")
	}

	maxAttempts := defaultMaxAttempts
	if command.MaxAttempts != nil {
		maxAttempts = *command.MaxAttempts
	}
	if maxAttempts < 1 || maxAttempts > 20 {
		return nil, invalidControlInput("max_attempts must be between 1 and 20")
	}

	retryBackoffSeconds := defaultRetryBackoffSeconds
	if command.RetryBackoffSeconds != nil {
		retryBackoffSeconds = *command.RetryBackoffSeconds
	}
	if retryBackoffSeconds < 0 || retryBackoffSeconds > 86400 {
		return nil, invalidControlInput("retry_backoff_seconds must be between 0 and 86400")
	}

	enabled := true
	if command.Enabled != nil {
		enabled = *command.Enabled
	}

	record, err := s.repo.CreateTask(ctx, CreateTaskInput{
		Name:                name,
		Description:         description,
		TaskType:            taskType,
		Payload:             normalizedPayload,
		TimeoutSeconds:      timeoutSeconds,
		MaxAttempts:         maxAttempts,
		RetryBackoffSeconds: retryBackoffSeconds,
		Enabled:             enabled,
	})
	if err != nil {
		return nil, err
	}
	if record == nil {
		return nil, errors.New("repository returned nil task")
	}
	return record, nil
}

func (s *Service) TriggerManualExecution(
	ctx context.Context,
	command TriggerManualExecutionCommand,
) (*ExecutionRecord, error) {
	if s == nil || s.repo == nil {
		return nil, ErrControlRepositoryUnavailable
	}

	taskID := strings.TrimSpace(command.TaskID)
	parsedTaskID, err := uuid.Parse(taskID)
	if err != nil {
		return nil, invalidControlInput("task_id must be a valid UUID")
	}
	taskID = parsedTaskID.String()

	idempotencyKey := strings.TrimSpace(command.IdempotencyKey)
	if idempotencyKey == "" {
		return nil, invalidControlInput("Idempotency-Key header is required")
	}
	if !utf8.ValidString(idempotencyKey) || len(idempotencyKey) > maxIdempotencyKeyBytes {
		return nil, invalidControlInput(
			fmt.Sprintf("Idempotency-Key must be valid UTF-8 and at most %d bytes", maxIdempotencyKeyBytes),
		)
	}

	record, err := s.repo.CreateManualExecution(ctx, CreateManualExecutionInput{
		TaskID:         taskID,
		IdempotencyKey: idempotencyKey,
		ScheduledAt:    s.now().UTC(),
		ActorID:        controlAPIActorID,
	})
	if err != nil {
		return nil, err
	}
	if record == nil {
		return nil, errors.New("repository returned nil execution")
	}
	return record, nil
}

func (s *Service) CreateSchedule(
	ctx context.Context,
	command CreateScheduleCommand,
) (*ScheduleRecord, error) {
	if s == nil || s.repo == nil {
		return nil, ErrControlRepositoryUnavailable
	}

	taskID := strings.TrimSpace(command.TaskID)
	parsedTaskID, err := uuid.Parse(taskID)
	if err != nil {
		return nil, invalidControlInput("task_id must be a valid UUID")
	}
	taskID = parsedTaskID.String()

	scheduleType := strings.ToLower(strings.TrimSpace(command.ScheduleType))
	now := s.now().UTC()

	var record *ScheduleRecord
	switch scheduleType {
	case ScheduleTypeOnce:
		if command.RunAt == nil || command.RunAt.IsZero() {
			return nil, invalidControlInput("run_at is required for once schedule")
		}
		if strings.TrimSpace(command.CronExpression) != "" {
			return nil, invalidControlInput("cron_expression is not allowed for once schedule")
		}
		if strings.TrimSpace(command.Timezone) != "" {
			return nil, invalidControlInput("timezone is not allowed for once schedule")
		}

		runAt := command.RunAt.UTC()
		if !runAt.After(now) {
			return nil, invalidControlInput("run_at must be in the future")
		}

		record, err = s.repo.CreateOnceSchedule(ctx, CreateOnceScheduleInput{
			TaskID: taskID,
			RunAt:  runAt,
		})

	case ScheduleTypeCron:
		if command.RunAt != nil {
			return nil, invalidControlInput("run_at is not allowed for cron schedule")
		}

		expression := normalizeCronExpression(command.CronExpression)
		if !utf8.ValidString(expression) || len(expression) > maxCronExpressionBytes {
			return nil, invalidControlInput(
				fmt.Sprintf("cron_expression must be valid UTF-8 and at most %d bytes", maxCronExpressionBytes),
			)
		}

		timezone := strings.TrimSpace(command.Timezone)
		if timezone == "" {
			timezone = DefaultScheduleTimezone
		}
		if !utf8.ValidString(timezone) || len(timezone) > maxScheduleTimezoneBytes {
			return nil, invalidControlInput(
				fmt.Sprintf("timezone must be valid UTF-8 and at most %d bytes", maxScheduleTimezoneBytes),
			)
		}

		nextRunAt, scheduleErr := nextCronRun(expression, timezone, now)
		if scheduleErr != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidControlInput, scheduleErr)
		}

		record, err = s.repo.CreateCronSchedule(ctx, CreateCronScheduleInput{
			TaskID:         taskID,
			CronExpression: expression,
			Timezone:       timezone,
			NextRunAt:      nextRunAt,
		})

	default:
		return nil, invalidControlInput("schedule_type must be once or cron")
	}
	if err != nil {
		return nil, err
	}
	if record == nil {
		return nil, errors.New("repository returned nil schedule")
	}
	return record, nil
}

func (s *Service) GetExecutionDetail(
	ctx context.Context,
	executionID string,
) (*ExecutionDetail, error) {
	if s == nil || s.repo == nil {
		return nil, ErrControlRepositoryUnavailable
	}

	executionID = strings.TrimSpace(executionID)
	parsedExecutionID, err := uuid.Parse(executionID)
	if err != nil {
		return nil, invalidControlInput("execution_id must be a valid UUID")
	}
	executionID = parsedExecutionID.String()

	detail, err := s.repo.GetExecutionDetail(ctx, executionID)
	if err != nil {
		return nil, err
	}
	if detail == nil {
		return nil, errors.New("repository returned nil execution detail")
	}
	return detail, nil
}

func invalidControlInput(message string) error {
	return fmt.Errorf("%w: %s", ErrInvalidControlInput, message)
}
