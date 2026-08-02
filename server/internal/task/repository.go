package task

import (
	"context"
	"errors"
	"time"
)

var (
	ErrTaskNotFound                 = errors.New("task not found")
	ErrExecutionNotFound            = errors.New("execution not found")
	ErrNoDueSchedule                = errors.New("no due schedule")
	ErrInvalidScheduleConfiguration = errors.New("invalid schedule configuration")
	ErrTaskUnavailable              = errors.New("task is disabled or archived")
	ErrIdempotencyConflict          = errors.New("idempotency key belongs to another request")
	ErrNoPendingExecution           = errors.New("no pending execution")
	ErrInvalidTransitionInput       = errors.New("invalid transition input")
	ErrAttemptStateConflict         = errors.New("attempt state conflict")
	ErrExecutionStateConflict       = errors.New("execution state conflict")
	ErrInvalidTerminalStatus        = errors.New("invalid terminal status")
	ErrNoRecoverableAttempt         = errors.New("no recoverable attempt")
)

type CreateTaskInput struct {
	Name                string
	Description         string
	TaskType            string
	Payload             []byte
	TimeoutSeconds      int
	MaxAttempts         int
	RetryBackoffSeconds int
	Enabled             bool
}

type TaskRecord struct {
	ID                  string
	Name                string
	Description         string
	TaskType            string
	Payload             []byte
	TimeoutSeconds      int
	MaxAttempts         int
	RetryBackoffSeconds int
	Enabled             bool
	ArchivedAt          *time.Time
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

type CreateManualExecutionInput struct {
	TaskID         string
	IdempotencyKey string
	ScheduledAt    time.Time
	ActorID        string
}

type ExecutionRecord struct {
	ID             string
	TaskID         string
	IdempotencyKey string
	Status         Status
	ScheduledAt    time.Time
	CreatedAt      time.Time
	Created        bool
}

type ExecutionDetail struct {
	ID                  string
	TaskID              string
	ScheduleID          *string
	IdempotencyKey      string
	TriggerType         string
	Status              Status
	ScheduledAt         time.Time
	NextDispatchAt      time.Time
	TaskType            string
	TimeoutSeconds      int
	MaxAttempts         int
	RetryBackoffSeconds int
	StartedAt           *time.Time
	FinishedAt          *time.Time
	CreatedAt           time.Time
	UpdatedAt           time.Time
	Attempts            []ExecutionAttemptRecord
	Events              []ExecutionEventRecord
}

type ExecutionAttemptRecord struct {
	ID            string
	ExecutionID   string
	AttemptNo     int
	WorkerID      *string
	Status        AttemptStatus
	FencingToken  int64
	AckDeadlineAt *time.Time
	DeadlineAt    *time.Time
	StartedAt     *time.Time
	FinishedAt    *time.Time
	Output        []byte
	ErrorMessage  *string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type ExecutionEventRecord struct {
	ID          int64
	ExecutionID string
	AttemptID   *string
	EntityType  string
	EventType   string
	FromStatus  *string
	ToStatus    *string
	ActorType   string
	ActorID     *string
	Message     *string
	Metadata    []byte
	CreatedAt   time.Time
}

// ControlRepository 是控制 API 所需的最小持久化边界。
// 它与调度循环使用的 ExecutionRepository 分开，避免测试替身被迫实现无关方法。
type ControlRepository interface {
	CreateTask(
		ctx context.Context,
		input CreateTaskInput,
	) (*TaskRecord, error)

	CreateManualExecution(
		ctx context.Context,
		input CreateManualExecutionInput,
	) (*ExecutionRecord, error)

	CreateOnceSchedule(
		ctx context.Context,
		input CreateOnceScheduleInput,
	) (*ScheduleRecord, error)

	CreateCronSchedule(
		ctx context.Context,
		input CreateCronScheduleInput,
	) (*ScheduleRecord, error)

	GetExecutionDetail(
		ctx context.Context,
		executionID string,
	) (*ExecutionDetail, error)
}

type ExecutionRepository interface {
	CreateManualExecution(
		ctx context.Context,
		input CreateManualExecutionInput,
	) (*ExecutionRecord, error)

	MaterializeNextDueSchedule(
		ctx context.Context,
		input MaterializeNextDueScheduleInput,
	) (*MaterializedExecution, error)

	ScheduleNextExecution(
		ctx context.Context,
		input ScheduleNextExecutionInput,
	) (*ScheduledExecution, error)

	MarkExecutionRunning(
		ctx context.Context,
		input MarkExecutionRunningInput,
	) error

	FinalizeExecutionAttempt(
		ctx context.Context,
		input FinalizeExecutionAttemptInput,
	) (*FinalizeExecutionAttemptResult, error)

	RecoverExpiredAttempt(
		ctx context.Context,
		input RecoverExpiredAttemptInput,
	) (*RecoveryResult, error)
}

type ScheduleNextExecutionInput struct {
	Now           time.Time
	AckDeadlineAt time.Time
	ActorID       string
}

type ScheduledExecution struct {
	ID                  string
	TaskID              string
	Status              Status
	ScheduledAt         time.Time
	TaskType            string
	TaskPayload         []byte
	TimeoutSeconds      int
	MaxAttempts         int
	RetryBackoffSeconds int
	Attempt             ScheduledAttempt
}
type ScheduledAttempt struct {
	ID            string
	Number        int
	Status        AttemptStatus
	FencingToken  int64
	AckDeadlineAt time.Time
	CreatedAt     time.Time
}

type MarkExecutionRunningInput struct {
	ExecutionID  string
	AttemptID    string
	FencingToken int64
	WorkerID     string
	StartedAt    time.Time
	DeadlineAt   time.Time
	ActorID      string
}

type FinalizeExecutionAttemptInput struct {
	ExecutionID  string
	AttemptID    string
	FencingToken int64
	Status       Status
	Retryable    bool
	Output       []byte
	ErrorMessage string
	FinishedAt   time.Time
	WorkerID     string
}

type FinalizeExecutionAttemptResult struct {
	ExecutionID     string
	AttemptID       string
	AttemptNo       int
	AttemptStatus   AttemptStatus
	ExecutionStatus Status
	WillRetry       bool
	NextDispatchAt  *time.Time
}

type RecoverExpiredAttemptInput struct {
	Now     time.Time
	ActorID string
}

type RecoveryResult struct {
	ExecutionID string
	AttemptID   string
	AttemptNo   int
	WorkerID    string

	PreviousExecutionStatus Status
	ExecutionStatus         Status

	PreviousAttemptStatus AttemptStatus
	AttemptStatus         AttemptStatus

	NextDispatchAt *time.Time
}
