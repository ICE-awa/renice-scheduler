package task

import "fmt"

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

func terminalAttemptStatus(status Status) (AttemptStatus, error) {
	switch status {
	case StatusSuccess:
		return AttemptStatusSuccess, nil
	case StatusFailed:
		return AttemptStatusFailed, nil
	case StatusTimeout:
		return AttemptStatusTimeout, nil
	case StatusCancelled:
		return AttemptStatusCancelled, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidTerminalStatus, status)
	}
}
