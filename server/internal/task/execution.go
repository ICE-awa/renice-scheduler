package task

import "fmt"

type Status string

const (
	StatusPending   Status = "pending"
	StatusScheduled Status = "scheduled"
	StatusRunning   Status = "running"
	StatusSuccess   Status = "success"
	StatusFailed    Status = "failed"
	StatusTimeout   Status = "timeout"
	StatusCancelled Status = "cancelled"
)

type Task struct {
	ID   string
	Name string
}

type Execution struct {
	ID      string
	TaskID  string
	Attempt int
	Status  Status
}

var allowedTransitions = map[Status]map[Status]struct{}{
	StatusPending: {
		StatusScheduled: {},
	},
	StatusScheduled: {
		StatusRunning: {},
		StatusPending: {},
		StatusFailed:  {},
	},
	StatusRunning: {
		StatusPending:   {},
		StatusSuccess:   {},
		StatusFailed:    {},
		StatusTimeout:   {},
		StatusCancelled: {},
	},
}

func (execution *Execution) Transition(to Status) error {
	allowedNext, exists := allowedTransitions[execution.Status]
	if !exists {
		return fmt.Errorf("cannot transition terminal status %q to %q", execution.Status, to)
	}

	if _, allowed := allowedNext[to]; !allowed {
		return fmt.Errorf("cannot transition status %q to %q", execution.Status, to)
	}

	execution.Status = to
	return nil
}

func shouldRetryWorkerResult(
	status Status,
	retryable bool,
	attemptNo int,
	maxAttempts int,
) bool {
	if !retryable ||
		attemptNo <= 0 ||
		maxAttempts <= 0 ||
		attemptNo >= maxAttempts {
		return false
	}

	switch status {
	case StatusFailed, StatusTimeout:
		return true
	default:
		return false
	}
}
