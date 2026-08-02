package worker

import (
	"context"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
)

type Executor interface {
	Execute(
		ctx context.Context,
		assignment *workerv1.TaskAssignment,
	) *workerv1.TaskResult
}

type ExecutorFunc func(
	ctx context.Context,
	assignment *workerv1.TaskAssignment,
) *workerv1.TaskResult

func (f ExecutorFunc) Execute(
	ctx context.Context,
	assignment *workerv1.TaskAssignment,
) *workerv1.TaskResult {
	return f(ctx, assignment)
}

func defaultExecute(
	ctx context.Context,
	assignment *workerv1.TaskAssignment,
) *workerv1.TaskResult {
	return &workerv1.TaskResult{
		ExecutionId:  assignment.ExecutionId,
		AttemptId:    assignment.AttemptId,
		FencingToken: assignment.FencingToken,
		Status:       workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		Output:       []byte{},
	}
}
