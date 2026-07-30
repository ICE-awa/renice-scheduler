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
	"google.golang.org/protobuf/types/known/timestamppb"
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

// 创建一条字段完整、deadline 合法的测试 Assignment。
func newTestAssignment(
	id string,
	fencingToken int64,
) *workerv1.TaskAssignment {
	return &workerv1.TaskAssignment{
		TaskId:       "task-" + id,
		ExecutionId:  "execution-" + id,
		AttemptId:    "attempt-" + id,
		FencingToken: fencingToken,
		TaskType:     "mock",
		Payload:      []byte(`{"source":"test"}`),
		DeadlineAt:   timestamppb.New(time.Now().Add(time.Minute)),
	}
}

func sendAssignment(
	t *testing.T,
	stream workerv1.WorkerService_ConnectClient,
	assignment *workerv1.TaskAssignment,
) {
	t.Helper()

	err := stream.Send(&workerv1.SchedulerMessage{
		Body: &workerv1.SchedulerMessage_Assignment{
			Assignment: assignment,
		},
	})
	if err != nil {
		t.Fatalf("stream.Send() error = %v", err)
	}
}

// Heartbeat 允许穿插，但 Result 绝对不能出现在 ACK 前面。
func recvAckBeforeResult(
	t *testing.T,
	stream workerv1.WorkerService_ConnectClient,
) *workerv1.AssignmentAck {
	t.Helper()

	for {
		msg, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv() while waiting for ack: %v", err)
		}

		switch body := msg.Body.(type) {
		case *workerv1.WorkerMessage_Heartbeat:
			continue

		case *workerv1.WorkerMessage_Ack:
			if body.Ack == nil {
				t.Fatal("received nil assignment ack")
			}
			return body.Ack

		case *workerv1.WorkerMessage_Result:
			t.Fatalf(
				"received result for attempt %q before ack",
				body.Result.AttemptId,
			)

		default:
			t.Fatalf("unexpected worker message type %T", msg.Body)
		}
	}
}

func recvResult(
	t *testing.T,
	stream workerv1.WorkerService_ConnectClient,
) *workerv1.TaskResult {
	t.Helper()

	for {
		msg, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv() while waiting for result: %v", err)
		}

		switch body := msg.Body.(type) {
		case *workerv1.WorkerMessage_Heartbeat:
			continue

		case *workerv1.WorkerMessage_Result:
			if body.Result == nil {
				t.Fatal("received nil task result")
			}
			return body.Result

		case *workerv1.WorkerMessage_Ack:
			t.Fatalf(
				"received unexpected ack for attempt %q",
				body.Ack.AttemptId,
			)

		default:
			t.Fatalf("unexpected worker message type %T", msg.Body)
		}
	}
}

func assertAckIdentity(
	t *testing.T,
	ack *workerv1.AssignmentAck,
	assignment *workerv1.TaskAssignment,
) {
	t.Helper()

	if ack.ExecutionId != assignment.ExecutionId {
		t.Fatalf(
			"ack execution_id = %q, want %q",
			ack.ExecutionId,
			assignment.ExecutionId,
		)
	}
	if ack.AttemptId != assignment.AttemptId {
		t.Fatalf(
			"ack attempt_id = %q, want %q",
			ack.AttemptId,
			assignment.AttemptId,
		)
	}
	if ack.FencingToken != assignment.FencingToken {
		t.Fatalf(
			"ack fencing_token = %d, want %d",
			ack.FencingToken,
			assignment.FencingToken,
		)
	}
}

func assertResultIdentity(
	t *testing.T,
	result *workerv1.TaskResult,
	assignment *workerv1.TaskAssignment,
) {
	t.Helper()

	if result.ExecutionId != assignment.ExecutionId {
		t.Fatalf(
			"result execution_id = %q, want %q",
			result.ExecutionId,
			assignment.ExecutionId,
		)
	}
	if result.AttemptId != assignment.AttemptId {
		t.Fatalf(
			"result attempt_id = %q, want %q",
			result.AttemptId,
			assignment.AttemptId,
		)
	}
	if result.FencingToken != assignment.FencingToken {
		t.Fatalf(
			"result fencing_token = %d, want %d",
			result.FencingToken,
			assignment.FencingToken,
		)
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
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", name)
	}
}

func completedResult() *workerv1.TaskResult {
	return &workerv1.TaskResult{
		Status: workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		Output: []byte("completed"),
	}
}

func TestConnectAcknowledgesAndExecutesAssignment(t *testing.T) {
	executor := ExecutorFunc(
		func(
			ctx context.Context,
			assignment *workerv1.TaskAssignment,
		) *workerv1.TaskResult {
			_ = ctx
			_ = assignment

			// 故意不填写三元组，验证 Server 会强制补全。
			return completedResult()
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	assignment := newTestAssignment("first", 101)
	sendAssignment(t, stream, assignment)

	// Worker 必须先发送 Accepted ACK。
	ack := recvAckBeforeResult(t, stream)
	assertAckIdentity(t, ack, assignment)

	if ack.Status !=
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED {
		t.Fatalf("ack status = %v, want accepted", ack.Status)
	}
	if ack.Reason != "" {
		t.Fatalf("ack reason = %q, want empty", ack.Reason)
	}

	result := recvResult(t, stream)
	assertResultIdentity(t, result, assignment)

	if result.Status !=
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED {
		t.Fatalf("result status = %v, want completed", result.Status)
	}
	if string(result.Output) != "completed" {
		t.Fatalf(
			"result output = %q, want completed",
			string(result.Output),
		)
	}
}

func TestBusyWorkerRejectsSecondAssignment(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	executor := ExecutorFunc(
		func(
			ctx context.Context,
			assignment *workerv1.TaskAssignment,
		) *workerv1.TaskResult {
			close(started)

			select {
			case <-release:
				return completedResult()

			case <-ctx.Done():
				return &workerv1.TaskResult{
					Status: workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
					Error:  ctx.Err().Error(),
				}
			}
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	first := newTestAssignment("first", 101)
	sendAssignment(t, stream, first)

	firstAck := recvAckBeforeResult(t, stream)
	assertAckIdentity(t, firstAck, first)

	if firstAck.Status !=
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED {
		t.Fatalf("first ack status = %v, want accepted", firstAck.Status)
	}

	waitSignal(t, started, "first assignment start")

	second := newTestAssignment("second", 102)
	sendAssignment(t, stream, second)

	secondAck := recvAckBeforeResult(t, stream)
	assertAckIdentity(t, secondAck, second)

	if secondAck.Status !=
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_REJECTED {
		t.Fatalf(
			"second ack status = %v, want rejected",
			secondAck.Status,
		)
	}
	if secondAck.Reason != rejectWorkerBusy {
		t.Fatalf(
			"second ack reason = %q, want %q",
			secondAck.Reason,
			rejectWorkerBusy,
		)
	}

	close(release)

	result := recvResult(t, stream)
	assertResultIdentity(t, result, first)

	if result.Status !=
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED {
		t.Fatalf("result status = %v, want completed", result.Status)
	}
}

func TestAssignmentDeadlineReturnsTimeout(t *testing.T) {
	executor := ExecutorFunc(
		func(
			ctx context.Context,
			assignment *workerv1.TaskAssignment,
		) *workerv1.TaskResult {
			<-ctx.Done()

			// Executor 返回 failed，但 Server 应根据 context
			// 的 DeadlineExceeded 将最终状态修正为 timeout。
			return &workerv1.TaskResult{
				Status: workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
				Error:  ctx.Err().Error(),
			}
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	assignment := newTestAssignment("timeout", 201)
	assignment.DeadlineAt = timestamppb.New(
		time.Now().Add(time.Second),
	)

	sendAssignment(t, stream, assignment)

	ack := recvAckBeforeResult(t, stream)
	assertAckIdentity(t, ack, assignment)

	if ack.Status !=
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED {
		t.Fatalf("ack status = %v, want accepted", ack.Status)
	}

	result := recvResult(t, stream)
	assertResultIdentity(t, result, assignment)

	if result.Status !=
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT {
		t.Fatalf("result status = %v, want timeout", result.Status)
	}
	if result.Error != context.DeadlineExceeded.Error() {
		t.Fatalf(
			"result error = %q, want %q",
			result.Error,
			context.DeadlineExceeded.Error(),
		)
	}
	if result.FailureDisposition !=
		workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE {
		t.Fatalf(
			"result failure disposition = %v, want retryable",
			result.FailureDisposition,
		)
	}
}

func TestMissingFailureDispositionDefaultsToPermanent(t *testing.T) {
	server := NewServerWithExecutor(
		"worker-test",
		ExecutorFunc(func(
			ctx context.Context,
			assignment *workerv1.TaskAssignment,
		) *workerv1.TaskResult {
			return &workerv1.TaskResult{
				Status: workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
				Error:  "invalid task payload",
			}
		}),
	)

	result := server.executeAssignment(
		context.Background(),
		newTestAssignment("missing-disposition", 202),
	)

	if result.Status != workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED {
		t.Fatalf("result status = %v, want failed", result.Status)
	}
	if result.FailureDisposition !=
		workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT {
		t.Fatalf(
			"result failure disposition = %v, want permanent",
			result.FailureDisposition,
		)
	}
}

func TestInvalidAssignmentIsRejected(t *testing.T) {
	executed := make(chan struct{}, 1)

	executor := ExecutorFunc(
		func(
			ctx context.Context,
			assignment *workerv1.TaskAssignment,
		) *workerv1.TaskResult {
			executed <- struct{}{}
			return completedResult()
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	assignment := newTestAssignment("invalid", 301)
	assignment.DeadlineAt = nil

	sendAssignment(t, stream, assignment)

	ack := recvAckBeforeResult(t, stream)
	assertAckIdentity(t, ack, assignment)

	if ack.Status !=
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_REJECTED {
		t.Fatalf("ack status = %v, want rejected", ack.Status)
	}
	if ack.Reason != rejectDeadlineRequired {
		t.Fatalf(
			"ack reason = %q, want %q",
			ack.Reason,
			rejectDeadlineRequired,
		)
	}

	select {
	case <-executed:
		t.Fatal("executor ran for rejected assignment")

	case <-time.After(100 * time.Millisecond):
		// 一小段时间内 Executor 没启动，符合预期。
	}
}

func TestAssignmentStopsAfterClientClose(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})

	executor := ExecutorFunc(
		func(
			ctx context.Context,
			assignment *workerv1.TaskAssignment,
		) *workerv1.TaskResult {
			close(started)
			<-ctx.Done()
			close(stopped)

			return &workerv1.TaskResult{
				Status: workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
				Error:  ctx.Err().Error(),
			}
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	assignment := newTestAssignment("client-close", 401)
	sendAssignment(t, stream, assignment)

	ack := recvAckBeforeResult(t, stream)
	if ack.Status !=
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED {
		t.Fatalf("ack status = %v, want accepted", ack.Status)
	}

	waitSignal(t, started, "assignment start")

	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend() error = %v", err)
	}

	waitSignal(t, stopped, "executor stop after client close")
}

func TestConnectStopsAfterContextCancel(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})

	executor := ExecutorFunc(
		func(
			ctx context.Context,
			assignment *workerv1.TaskAssignment,
		) *workerv1.TaskResult {
			close(started)
			<-ctx.Done()
			close(stopped)

			return &workerv1.TaskResult{
				Status: workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
				Error:  ctx.Err().Error(),
			}
		},
	)

	client := newTestClient(t, executor)

	ctx, cancel := context.WithCancel(context.Background())

	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	assignment := newTestAssignment("context-cancel", 501)
	sendAssignment(t, stream, assignment)

	ack := recvAckBeforeResult(t, stream)
	if ack.Status !=
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED {
		t.Fatalf("ack status = %v, want accepted", ack.Status)
	}

	waitSignal(t, started, "assignment start")

	cancel()

	waitSignal(t, stopped, "executor cancellation")
}
