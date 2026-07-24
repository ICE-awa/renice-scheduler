package worker

import (
	"context"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
)

type Executor interface {
	Execute(
		ctx context.Context,
		task *workerv1.Task,
	) *workerv1.TaskResult
}

type ExecutorFunc func(
	ctx context.Context,
	task *workerv1.Task,
) *workerv1.TaskResult

func (f ExecutorFunc) Execute(
	ctx context.Context,
	task *workerv1.Task,
) *workerv1.TaskResult {
	return f(ctx, task)
}

func defaultExecute(
	ctx context.Context,
	task *workerv1.Task,
) *workerv1.TaskResult {
	return &workerv1.TaskResult{
		TaskId:  task.TaskId,
		Success: true,
		Output:  []byte{},
		Status:  workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
	}
}
