package worker

import (
	"context"
	"net"
	"testing"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

const testBufferSize = 1024 * 1024

func newTestClient(
	t *testing.T,
	executor Executor,
) workerv1.WorkerServiceClient {
	t.Helper()

	listener := bufconn.Listen(testBufferSize)
	grpcServer := grpc.NewServer()

	workerv1.RegisterWorkerServiceServer(
		grpcServer,
		NewServerWithExecutor("worker-test", executor),
	)

	go func() {
		_ = grpcServer.Serve(listener)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///worker-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(
			func(context.Context, string) (net.Conn, error) {
				return listener.Dial()
			},
		),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
		grpcServer.Stop()
		_ = listener.Close()
	})

	return workerv1.NewWorkerServiceClient(conn)
}

func recvResult(
	t *testing.T,
	stream workerv1.WorkerService_ConnectClient,
) *workerv1.TaskResult {
	t.Helper()

	for {
		msg, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv() error = %v", err)
		}

		body, ok := msg.Body.(*workerv1.WorkerMessage_Result)
		if ok {
			return body.Result
		}
	}
}

func waitSignal(
	t *testing.T,
	ch <-chan struct{},
	name string,
) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", name)
	}
}

func completedResult(taskID string) *workerv1.TaskResult {
	return &workerv1.TaskResult{
		TaskId:  taskID,
		Success: true,
		Status:  workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
	}
}

func TestConnectExecutesTask(t *testing.T) {
	executor := ExecutorFunc(
		func(
			ctx context.Context,
			task *workerv1.Task,
		) *workerv1.TaskResult {
			return completedResult(task.TaskId)
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	err = stream.Send(&workerv1.SchedulerMessage{
		Body: &workerv1.SchedulerMessage_Task{
			Task: &workerv1.Task{
				TaskId: "task-1",
				Type:   "mock",
			},
		},
	})
	if err != nil {
		t.Fatalf("Stream.Send() error = %v", err)
	}

	result := recvResult(t, stream)

	if result.TaskId != "task-1" {
		t.Fatalf("task id = %v, want %v", result.TaskId, "task-1")
	}

	if !result.Success {
		t.Fatalf("success = false, want true")
	}

	if result.Status != workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED {
		t.Fatalf("status = %v, want completed", result.Status)
	}
}

func TestBusyWorkerReturnsError(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	executor := ExecutorFunc(
		func(
			ctx context.Context,
			task *workerv1.Task,
		) *workerv1.TaskResult {
			close(started)

			select {
			case <-release:
				return completedResult(task.TaskId)
			case <-ctx.Done():
				return &workerv1.TaskResult{
					TaskId: task.TaskId,
					Error:  ctx.Err().Error(),
					Status: workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
				}
			}
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)
	defer cancel()

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	err = stream.Send(&workerv1.SchedulerMessage{
		Body: &workerv1.SchedulerMessage_Task{
			Task: &workerv1.Task{TaskId: "task-1"},
		},
	})
	if err != nil {
		t.Fatalf("send first task: %v", err)
	}

	waitSignal(t, started, "first task start")

	err = stream.Send(&workerv1.SchedulerMessage{
		Body: &workerv1.SchedulerMessage_Task{
			Task: &workerv1.Task{TaskId: "task-2"},
		},
	})
	if err != nil {
		t.Fatalf("send second task: %v", err)
	}

	rejected := recvResult(t, stream)

	if rejected.TaskId != "task-2" {
		t.Fatalf("rejected task = %q; want task-2", rejected.TaskId)
	}
	if rejected.Status != workerv1.TaskResultStatus_TASK_RESULT_STATUS_REJECTED {
		t.Fatalf("status = %v; want rejected", rejected.Status)
	}
	if rejected.Error != "worker_busy" {
		t.Fatalf("error = %q; want worker_busy", rejected.Error)
	}

	close(release)

	completed := recvResult(t, stream)
	if completed.TaskId != "task-1" {
		t.Fatalf("completed task = %q; want task-1", completed.TaskId)
	}
}

func TestTaskStopsAfterClientClose(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})

	executor := ExecutorFunc(
		func(
			ctx context.Context,
			task *workerv1.Task,
		) *workerv1.TaskResult {
			close(started)
			<-ctx.Done()
			close(stopped)
			return completedResult(task.TaskId)
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)
	defer cancel()

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	err = stream.Send(&workerv1.SchedulerMessage{
		Body: &workerv1.SchedulerMessage_Task{
			Task: &workerv1.Task{TaskId: "task-1"},
		},
	})
	if err != nil {
		t.Fatalf("stream.Send() error = %v", err)
	}

	waitSignal(t, started, "task start")

	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend() error = %v", err)
	}

	waitSignal(t, stopped, "task stop after client close")
}

func TestConnectStopsAfterContextCancel(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})

	executor := ExecutorFunc(
		func(
			ctx context.Context,
			task *workerv1.Task,
		) *workerv1.TaskResult {
			close(started)
			<-ctx.Done()
			close(stopped)

			return &workerv1.TaskResult{
				TaskId: task.TaskId,
				Error:  ctx.Err().Error(),
				Status: workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			}
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithCancel(context.Background())

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	err = stream.Send(&workerv1.SchedulerMessage{
		Body: &workerv1.SchedulerMessage_Task{
			Task: &workerv1.Task{TaskId: "task-1"},
		},
	})
	if err != nil {
		t.Fatalf("stream.Send() error = %v", err)
	}

	waitSignal(t, started, "task start")

	cancel()

	waitSignal(t, stopped, "executor cancellation")
}
