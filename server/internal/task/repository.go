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
}
