package scheduler

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fakeWorkerStream 只实现 Scheduler 实际使用的 Send 和 Recv。
// 不需要启动真实 gRPC Server，就可以测试 Dispatch 和 ACK 协作。
type fakeWorkerStream struct {
	sentCh chan *workerv1.SchedulerMessage
	recvCh chan fakeRecvEvent
}

type fakeRecvEvent struct {
	msg *workerv1.WorkerMessage
	err error
}

func newFakeWorkerStream() *fakeWorkerStream {
	return &fakeWorkerStream{
		sentCh: make(chan *workerv1.SchedulerMessage, 8),
		recvCh: make(chan fakeRecvEvent, 8),
	}
}

func (f *fakeWorkerStream) Send(
	msg *workerv1.SchedulerMessage,
) error {
	f.sentCh <- msg
	return nil
}

func (f *fakeWorkerStream) Recv() (
	*workerv1.WorkerMessage,
	error,
) {
	event, ok := <-f.recvCh
	if !ok {
		return nil, io.EOF
	}

	return event.msg, event.err
}

type schedulerTestHarness struct {
	scheduler   *Scheduler
	worker      *workerConn
	stream      *fakeWorkerStream
	workerKey   string
	handlerDone chan struct{}
}

func newSchedulerTestHarness(
	t *testing.T,
	ackTimeout time.Duration,
) *schedulerTestHarness {
	t.Helper()

	stream := newFakeWorkerStream()

	worker := &workerConn{
		addr:   "worker-test:9000",
		state:  workerv1.WorkerState_WORKER_STATE_IDLE,
		stream: stream,
		done:   make(chan struct{}),
	}

	const workerKey = "/workers/worker-test"

	s := &Scheduler{
		workers: map[string]*workerConn{
			workerKey: worker,
		},
		assignmentAckTimeout: ackTimeout,
	}

	handlerDone := make(chan struct{})

	go func() {
		defer close(handlerDone)
		s.handleWorkerStream(workerKey, worker, stream)
	}()

	t.Cleanup(func() {
		// 让 fake Recv 返回 io.EOF，结束 handleWorkerStream。
		close(stream.recvCh)

		select {
		case <-handlerDone:
		case <-time.After(time.Second):
			t.Fatal("handleWorkerStream did not stop")
		}
	})

	return &schedulerTestHarness{
		scheduler:   s,
		worker:      worker,
		stream:      stream,
		workerKey:   workerKey,
		handlerDone: handlerDone,
	}
}

func newSchedulerTestAssignment(
	id string,
	fencingToken int64,
) *workerv1.TaskAssignment {
	return &workerv1.TaskAssignment{
		TaskId:       "task-" + id,
		ExecutionId:  "execution-" + id,
		AttemptId:    "attempt-" + id,
		FencingToken: fencingToken,
		TaskType:     "mock",
		Payload:      []byte(`{"source":"scheduler-test"}`),
		DeadlineAt: timestamppb.New(
			time.Now().Add(time.Minute),
		),
	}
}

func startDispatch(
	ctx context.Context,
	h *schedulerTestHarness,
	assignment *workerv1.TaskAssignment,
) <-chan error {
	resultCh := make(chan error, 1)

	go func() {
		resultCh <- h.scheduler.Dispatch(ctx, assignment)
	}()

	return resultCh
}

func waitSentAssignment(
	t *testing.T,
	h *schedulerTestHarness,
) *workerv1.TaskAssignment {
	t.Helper()

	select {
	case msg := <-h.stream.sentCh:
		body, ok := msg.Body.(*workerv1.SchedulerMessage_Assignment)
		if !ok {
			t.Fatalf(
				"sent message type = %T, want assignment",
				msg.Body,
			)
		}
		if body.Assignment == nil {
			t.Fatal("sent assignment is nil")
		}

		return body.Assignment

	case <-time.After(time.Second):
		t.Fatal("timed out waiting for sent assignment")
		return nil
	}
}

func sendAssignmentAck(
	h *schedulerTestHarness,
	assignment *workerv1.TaskAssignment,
	status workerv1.AssignmentAckStatus,
	reason string,
) {
	h.stream.recvCh <- fakeRecvEvent{
		msg: &workerv1.WorkerMessage{
			WorkerId: "worker-test",
			Body: &workerv1.WorkerMessage_Ack{
				Ack: &workerv1.AssignmentAck{
					ExecutionId:  assignment.ExecutionId,
					AttemptId:    assignment.AttemptId,
					FencingToken: assignment.FencingToken,
					Status:       status,
					Reason:       reason,
				},
			},
		},
	}
}

func waitDispatchResult(
	t *testing.T,
	resultCh <-chan error,
) error {
	t.Helper()

	select {
	case err := <-resultCh:
		return err

	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Dispatch result")
		return nil
	}
}

type workerSnapshot struct {
	state         workerv1.WorkerState
	executionID   string
	attemptID     string
	fencingToken  int64
	hasPendingAck bool
}

func snapshotWorker(
	s *Scheduler,
	worker *workerConn,
) workerSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	return workerSnapshot{
		state:         worker.state,
		executionID:   worker.currentExecutionID,
		attemptID:     worker.currentAttemptID,
		fencingToken:  worker.currentFencingToken,
		hasPendingAck: worker.pendingAck != nil,
	}
}

func assertChannelOpen(
	t *testing.T,
	ch <-chan struct{},
) {
	t.Helper()

	select {
	case <-ch:
		t.Fatal("channel is closed, want open")
	default:
	}
}

func assertChannelClosed(
	t *testing.T,
	ch <-chan struct{},
) {
	t.Helper()

	select {
	case <-ch:
	default:
		t.Fatal("channel is open, want closed")
	}
}

func TestDispatchWaitsForAcceptedAck(t *testing.T) {
	h := newSchedulerTestHarness(t, time.Second)
	assignment := newSchedulerTestAssignment("accepted", 101)

	resultCh := startDispatch(
		context.Background(),
		h,
		assignment,
	)

	sent := waitSentAssignment(t, h)
	if sent.AttemptId != assignment.AttemptId {
		t.Fatalf(
			"sent attempt_id = %q, want %q",
			sent.AttemptId,
			assignment.AttemptId,
		)
	}

	// Send 已经完成，但 ACK 尚未到达，Dispatch 不应提前返回。
	select {
	case err := <-resultCh:
		t.Fatalf(
			"Dispatch returned before ACK, error = %v",
			err,
		)
	default:
	}

	sendAssignmentAck(
		h,
		assignment,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)

	if err := waitDispatchResult(t, resultCh); err != nil {
		t.Fatalf("Dispatch() error = %v, want nil", err)
	}

	got := snapshotWorker(h.scheduler, h.worker)

	if got.state != workerv1.WorkerState_WORKER_STATE_BUSY {
		t.Fatalf("worker state = %v, want BUSY", got.state)
	}
	if got.executionID != assignment.ExecutionId {
		t.Fatalf(
			"execution_id = %q, want %q",
			got.executionID,
			assignment.ExecutionId,
		)
	}
	if got.attemptID != assignment.AttemptId {
		t.Fatalf(
			"attempt_id = %q, want %q",
			got.attemptID,
			assignment.AttemptId,
		)
	}
	if got.fencingToken != assignment.FencingToken {
		t.Fatalf(
			"fencing_token = %d, want %d",
			got.fencingToken,
			assignment.FencingToken,
		)
	}
	if got.hasPendingAck {
		t.Fatal("pendingAck still exists after Accepted ACK")
	}

	// Accepted 后连接必须保持可用，等待 Result。
	assertChannelOpen(t, h.worker.done)
}

func TestDispatchReturnsRejectedAck(t *testing.T) {
	h := newSchedulerTestHarness(t, time.Second)
	assignment := newSchedulerTestAssignment("rejected", 201)

	resultCh := startDispatch(
		context.Background(),
		h,
		assignment,
	)

	_ = waitSentAssignment(t, h)

	sendAssignmentAck(
		h,
		assignment,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_REJECTED,
		"worker_busy",
	)

	err := waitDispatchResult(t, resultCh)
	if !errors.Is(err, ErrAssignmentRejected) {
		t.Fatalf(
			"Dispatch() error = %v, want ErrAssignmentRejected",
			err,
		)
	}

	got := snapshotWorker(h.scheduler, h.worker)

	if got.state != workerv1.WorkerState_WORKER_STATE_IDLE {
		t.Fatalf("worker state = %v, want IDLE", got.state)
	}
	if got.executionID != "" {
		t.Fatalf(
			"execution_id = %q, want empty",
			got.executionID,
		)
	}
	if got.attemptID != "" {
		t.Fatalf(
			"attempt_id = %q, want empty",
			got.attemptID,
		)
	}
	if got.fencingToken != 0 {
		t.Fatalf(
			"fencing_token = %d, want 0",
			got.fencingToken,
		)
	}
	if got.hasPendingAck {
		t.Fatal("pendingAck still exists after Rejected ACK")
	}

	// Worker 明确拒绝且没有执行，可以继续复用连接。
	assertChannelOpen(t, h.worker.done)
}

func TestDispatchIgnoresStaleAck(t *testing.T) {
	h := newSchedulerTestHarness(t, time.Second)
	assignment := newSchedulerTestAssignment("current", 301)

	resultCh := startDispatch(
		context.Background(),
		h,
		assignment,
	)

	_ = waitSentAssignment(t, h)

	staleAck := &workerv1.AssignmentAck{
		ExecutionId:  assignment.ExecutionId,
		AttemptId:    "old-attempt",
		FencingToken: assignment.FencingToken - 1,
		Status:       workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
	}

	// 直接测试 ACK 路由：三元组不匹配时必须返回 false。
	delivered := h.scheduler.deliverAssignmentAck(
		h.workerKey,
		h.worker,
		staleAck,
	)
	if delivered {
		t.Fatal("stale ACK was delivered to current Dispatch")
	}

	// stale ACK 不能结束当前 Dispatch。
	select {
	case err := <-resultCh:
		t.Fatalf(
			"Dispatch returned after stale ACK, error = %v",
			err,
		)
	default:
	}

	sendAssignmentAck(
		h,
		assignment,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)

	if err := waitDispatchResult(t, resultCh); err != nil {
		t.Fatalf("Dispatch() error = %v, want nil", err)
	}

	got := snapshotWorker(h.scheduler, h.worker)
	if got.state != workerv1.WorkerState_WORKER_STATE_BUSY {
		t.Fatalf("worker state = %v, want BUSY", got.state)
	}
}

func TestDispatchTimesOutWaitingForAck(t *testing.T) {
	h := newSchedulerTestHarness(t, 50*time.Millisecond)
	assignment := newSchedulerTestAssignment("timeout", 401)

	resultCh := startDispatch(
		context.Background(),
		h,
		assignment,
	)

	_ = waitSentAssignment(t, h)

	// 故意不发送任何 ACK。
	err := waitDispatchResult(t, resultCh)
	if !errors.Is(err, ErrAssignmentAckTimeout) {
		t.Fatalf(
			"Dispatch() error = %v, want ErrAssignmentAckTimeout",
			err,
		)
	}

	got := snapshotWorker(h.scheduler, h.worker)

	// 超时时任务状态未知，绝对不能恢复为 IDLE。
	if got.state != workerv1.WorkerState_WORKER_STATE_BUSY {
		t.Fatalf(
			"worker state = %v, want BUSY",
			got.state,
		)
	}
	if got.executionID != assignment.ExecutionId {
		t.Fatalf(
			"execution_id = %q, want %q",
			got.executionID,
			assignment.ExecutionId,
		)
	}
	if got.attemptID != assignment.AttemptId {
		t.Fatalf(
			"attempt_id = %q, want %q",
			got.attemptID,
			assignment.AttemptId,
		)
	}
	if got.hasPendingAck {
		t.Fatal("pendingAck still exists after timeout")
	}

	// 不确定状态必须关闭连接，等待 Worker 被移除和任务恢复。
	assertChannelClosed(t, h.worker.done)
}
