package task

import (
	"context"
	"errors"
	"time"
)

var (
	ErrTaskNotFound           = errors.New("task not found")
	ErrTaskUnavailable        = errors.New("task is disabled or archived")
	ErrIdempotencyConflict    = errors.New("idempotency key belongs to another request")
	ErrNoPendingExecution     = errors.New("no pending execution")
	ErrInvalidTransitionInput = errors.New("invalid transition input")
	ErrAttemptStateConflict   = errors.New("attempt state conflict")
	ErrExecutionStateConflict = errors.New("execution state conflict")
	ErrInvalidTerminalStatus  = errors.New("invalid terminal status")
	ErrNoRecoverableAttempt   = errors.New("no recoverable attempt")
)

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
}

type ExecutionRepository interface {
	CreateManualExecution(
		ctx context.Context,
		input CreateManualExecutionInput,
	) (*ExecutionRecord, error)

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
