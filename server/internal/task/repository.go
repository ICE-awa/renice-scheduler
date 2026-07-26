package task

import (
	"context"
	"errors"
	"time"
)

var (
	ErrTaskNotFound        = errors.New("task not found")
	ErrTaskUnavailable     = errors.New("task is disabled or archived")
	ErrIdempotencyConflict = errors.New("idempotency key belongs to another request")
	ErrNoPendingExecution  = errors.New("no pending execution")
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
}

type ScheduleNextExecutionInput struct {
	Now     time.Time
	ActorID string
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

type AttemptStatus string

const (
	AttemptStatusScheduled AttemptStatus = "scheduled"
	AttemptStatusRunning   AttemptStatus = "running"
	AttemptStatusSuccess   AttemptStatus = "success"
	AttemptStatusFailed    AttemptStatus = "failed"
	AttemptStatusTimeout   AttemptStatus = "timeout"
	AttemptStatusCancelled AttemptStatus = "cancelled"
	AttemptStatusRejected  AttemptStatus = "rejected"
)

type ScheduledAttempt struct {
	ID           string
	Number       int
	Status       AttemptStatus
	FencingToken int64
	CreatedAt    time.Time
}
