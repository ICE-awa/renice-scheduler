package scheduler

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"github.com/ICE-awa/renice-scheduler/internal/task"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const testSchedulerID = "scheduler-test"

func TestNewSchedulerRequiresID(t *testing.T) {
	t.Parallel()

	for _, id := range []string{"", " \t\n "} {
		_, err := NewScheduler(id, []string{"http://127.0.0.1:2379"}, nil)
		if !errors.Is(err, ErrSchedulerIDRequired) {
			t.Fatalf("NewScheduler(%q) error = %v, want ErrSchedulerIDRequired", id, err)
		}
	}
}

func TestNewSchedulerTrimsID(t *testing.T) {
	t.Parallel()

	s, err := NewScheduler(
		"  "+testSchedulerID+"  ",
		[]string{"http://127.0.0.1:2379"},
		nil,
	)
	if err != nil {
		t.Fatalf("NewScheduler() error = %v", err)
	}
	t.Cleanup(s.Close)

	if s.id != testSchedulerID {
		t.Fatalf("Scheduler id = %q, want %q", s.id, testSchedulerID)
	}
}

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

// fakeExecutionRepository 让 Scheduler 单测能够观察持久化调用，
// 不需要启动 PostgreSQL 或 etcd。
type fakeExecutionRepository struct {
	mu sync.Mutex

	scheduled         *task.ScheduledExecution
	scheduleErr       error
	markErr           error
	finalizeErr       error
	recoverErr        error
	materializeErr    error
	materializeErrors []error

	finalizeResult     *task.FinalizeExecutionAttemptResult
	returnNilFinalize  bool
	recoverResults     []*task.RecoveryResult
	materializeResults []*task.MaterializedExecution

	scheduleInputs    []task.ScheduleNextExecutionInput
	markInputs        []task.MarkExecutionRunningInput
	finalizeInputs    []task.FinalizeExecutionAttemptInput
	recoverInputs     []task.RecoverExpiredAttemptInput
	materializeInputs []task.MaterializeNextDueScheduleInput

	markStarted        chan struct{}
	markGate           <-chan struct{}
	finalizeStarted    chan struct{}
	finalizeGate       <-chan struct{}
	recoverStarted     chan struct{}
	materializeStarted chan struct{}
}

type fakeRepositorySnapshot struct {
	scheduleInputs    []task.ScheduleNextExecutionInput
	markInputs        []task.MarkExecutionRunningInput
	finalizeInputs    []task.FinalizeExecutionAttemptInput
	recoverInputs     []task.RecoverExpiredAttemptInput
	materializeInputs []task.MaterializeNextDueScheduleInput
}

func (r *fakeExecutionRepository) CreateManualExecution(
	_ context.Context,
	_ task.CreateManualExecutionInput,
) (*task.ExecutionRecord, error) {
	return nil, errors.New("unexpected CreateManualExecution call")
}

func (r *fakeExecutionRepository) MaterializeNextDueSchedule(
	_ context.Context,
	input task.MaterializeNextDueScheduleInput,
) (*task.MaterializedExecution, error) {
	r.mu.Lock()
	r.materializeInputs = append(r.materializeInputs, input)
	started := r.materializeStarted
	if len(r.materializeErrors) > 0 {
		err := r.materializeErrors[0]
		r.materializeErrors = r.materializeErrors[1:]
		r.mu.Unlock()
		notifyTestChannel(started)
		return nil, err
	}

	if len(r.materializeResults) > 0 {
		result := *r.materializeResults[0]
		r.materializeResults = r.materializeResults[1:]
		r.mu.Unlock()
		notifyTestChannel(started)
		return &result, nil
	}

	err := r.materializeErr
	r.mu.Unlock()
	notifyTestChannel(started)
	if err != nil {
		return nil, err
	}
	return nil, task.ErrNoDueSchedule
}

func (r *fakeExecutionRepository) ScheduleNextExecution(
	_ context.Context,
	input task.ScheduleNextExecutionInput,
) (*task.ScheduledExecution, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.scheduleInputs = append(r.scheduleInputs, input)
	if r.scheduleErr != nil {
		return nil, r.scheduleErr
	}
	if r.scheduled == nil {
		return nil, task.ErrNoPendingExecution
	}

	copy := *r.scheduled
	copy.TaskPayload = append([]byte(nil), r.scheduled.TaskPayload...)
	// 真实 repository 会返回刚刚持久化的 ACK deadline。
	copy.Attempt.AckDeadlineAt = input.AckDeadlineAt
	return &copy, nil
}

func (r *fakeExecutionRepository) MarkExecutionRunning(
	ctx context.Context,
	input task.MarkExecutionRunningInput,
) error {
	r.mu.Lock()
	r.markInputs = append(r.markInputs, input)
	err := r.markErr
	started := r.markStarted
	gate := r.markGate
	r.mu.Unlock()

	notifyTestChannel(started)

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return err
}

func (r *fakeExecutionRepository) FinalizeExecutionAttempt(
	ctx context.Context,
	input task.FinalizeExecutionAttemptInput,
) (*task.FinalizeExecutionAttemptResult, error) {
	r.mu.Lock()
	r.finalizeInputs = append(r.finalizeInputs, input)
	err := r.finalizeErr
	started := r.finalizeStarted
	gate := r.finalizeGate
	configuredResult := r.finalizeResult
	returnNil := r.returnNilFinalize
	r.mu.Unlock()

	notifyTestChannel(started)

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if err != nil {
		return nil, err
	}
	if returnNil {
		return nil, nil
	}
	if configuredResult != nil {
		result := *configuredResult
		return &result, nil
	}

	return &task.FinalizeExecutionAttemptResult{
		ExecutionID:     input.ExecutionID,
		AttemptID:       input.AttemptID,
		AttemptNo:       1,
		AttemptStatus:   fakeAttemptStatus(input.Status),
		ExecutionStatus: input.Status,
	}, nil
}

func fakeAttemptStatus(status task.Status) task.AttemptStatus {
	switch status {
	case task.StatusSuccess:
		return task.AttemptStatusSuccess
	case task.StatusFailed:
		return task.AttemptStatusFailed
	case task.StatusTimeout:
		return task.AttemptStatusTimeout
	case task.StatusCancelled:
		return task.AttemptStatusCancelled
	default:
		return ""
	}
}

func (r *fakeExecutionRepository) RecoverExpiredAttempt(
	_ context.Context,
	input task.RecoverExpiredAttemptInput,
) (*task.RecoveryResult, error) {
	r.mu.Lock()
	r.recoverInputs = append(r.recoverInputs, input)
	started := r.recoverStarted

	// 每调用一次就消费一个结果，模拟 repository 每次只锁定并恢复一条记录。
	if len(r.recoverResults) > 0 {
		result := *r.recoverResults[0]
		r.recoverResults = r.recoverResults[1:]
		r.mu.Unlock()

		notifyTestChannel(started)
		return &result, nil
	}

	err := r.recoverErr
	r.mu.Unlock()

	notifyTestChannel(started)
	if err != nil {
		return nil, err
	}

	return nil, task.ErrNoRecoverableAttempt
}

func (r *fakeExecutionRepository) snapshot() fakeRepositorySnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()

	return fakeRepositorySnapshot{
		scheduleInputs: append(
			[]task.ScheduleNextExecutionInput(nil),
			r.scheduleInputs...,
		),
		markInputs: append(
			[]task.MarkExecutionRunningInput(nil),
			r.markInputs...,
		),
		finalizeInputs: append(
			[]task.FinalizeExecutionAttemptInput(nil),
			r.finalizeInputs...,
		),
		recoverInputs: append(
			[]task.RecoverExpiredAttemptInput(nil),
			r.recoverInputs...,
		),
		materializeInputs: append(
			[]task.MaterializeNextDueScheduleInput(nil),
			r.materializeInputs...,
		),
	}
}

func notifyTestChannel(ch chan<- struct{}) {
	if ch == nil {
		return
	}

	select {
	case ch <- struct{}{}:
	default:
	}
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
	return newSchedulerTestHarnessWithRepository(t, ackTimeout, nil)
}

func newSchedulerTestHarnessWithRepository(
	t *testing.T,
	ackTimeout time.Duration,
	taskRepo task.ExecutionRepository,
) *schedulerTestHarness {
	t.Helper()

	stream := newFakeWorkerStream()

	worker := &workerConn{
		id:     "worker-test",
		addr:   "worker-test:9000",
		ctx:    context.Background(),
		state:  workerv1.WorkerState_WORKER_STATE_IDLE,
		stream: stream,
		done:   make(chan struct{}),
	}

	const workerKey = "/workers/worker-test"

	s := &Scheduler{
		id: testSchedulerID,
		workers: map[string]*workerConn{
			workerKey: worker,
		},
		assignmentAckTimeout: ackTimeout,
		taskRepo:             taskRepo,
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

func startDispatchNextExecution(
	ctx context.Context,
	h *schedulerTestHarness,
) <-chan error {
	resultCh := make(chan error, 1)

	go func() {
		resultCh <- h.scheduler.DispatchNextExecution(ctx)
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

func sendTaskResult(
	h *schedulerTestHarness,
	assignment *workerv1.TaskAssignment,
	status workerv1.TaskResultStatus,
	disposition workerv1.FailureDisposition,
	output []byte,
	errorMessage string,
) {
	h.stream.recvCh <- fakeRecvEvent{
		msg: &workerv1.WorkerMessage{
			WorkerId: "worker-test",
			Body: &workerv1.WorkerMessage_Result{
				Result: &workerv1.TaskResult{
					ExecutionId:        assignment.ExecutionId,
					AttemptId:          assignment.AttemptId,
					FencingToken:       assignment.FencingToken,
					Status:             status,
					FailureDisposition: disposition,
					Output:             output,
					Error:              errorMessage,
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

func waitForTestSignal(t *testing.T, ch <-chan struct{}, name string) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", name)
	}
}

func waitForWorkerState(
	t *testing.T,
	h *schedulerTestHarness,
	want workerv1.WorkerState,
) {
	t.Helper()

	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		if got := snapshotWorker(h.scheduler, h.worker); got.state == want {
			return
		}

		select {
		case <-deadline.C:
			got := snapshotWorker(h.scheduler, h.worker)
			t.Fatalf("worker state = %v, want %v", got.state, want)
		case <-ticker.C:
		}
	}
}

func waitForWorkerRemoval(t *testing.T, h *schedulerTestHarness) {
	t.Helper()

	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		h.scheduler.mu.Lock()
		_, exists := h.scheduler.workers[h.workerKey]
		h.scheduler.mu.Unlock()
		if !exists {
			return
		}

		select {
		case <-deadline.C:
			t.Fatal("worker was not removed")
		case <-ticker.C:
		}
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

func TestResultStatusToExecutionStatus(t *testing.T) {
	testCases := []struct {
		name    string
		input   workerv1.TaskResultStatus
		want    task.Status
		wantErr error
	}{
		{
			name:  "completed becomes success",
			input: workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
			want:  task.StatusSuccess,
		},
		{
			name:  "failed stays failed",
			input: workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			want:  task.StatusFailed,
		},
		{
			name:  "timeout stays timeout",
			input: workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT,
			want:  task.StatusTimeout,
		},
		{
			name:  "cancelled stays cancelled",
			input: workerv1.TaskResultStatus_TASK_RESULT_STATUS_CANCELLED,
			want:  task.StatusCancelled,
		},
		{
			name:    "unspecified is rejected",
			input:   workerv1.TaskResultStatus_TASK_RESULT_STATUS_UNSPECIFIED,
			wantErr: ErrInvalidTaskResult,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := resultStatusToExecutionStatus(testCase.input)
			if !errors.Is(err, testCase.wantErr) {
				t.Fatalf("error = %v, want %v", err, testCase.wantErr)
			}
			if got != testCase.want {
				t.Fatalf("status = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestResultFailureRetryable(t *testing.T) {
	testCases := []struct {
		name        string
		status      workerv1.TaskResultStatus
		disposition workerv1.FailureDisposition
		want        bool
		wantErr     error
	}{
		{
			name:   "completed result has no failure disposition",
			status: workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		},
		{
			name:        "completed result rejects retryable disposition",
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
			wantErr:     ErrInvalidTaskResult,
		},
		{
			name:        "failed result can be retryable",
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
			want:        true,
		},
		{
			name:        "failed result can be permanent",
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
		},
		{
			name:    "failed result requires disposition",
			status:  workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			wantErr: ErrInvalidTaskResult,
		},
		{
			name:        "timeout result can be retryable",
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
			want:        true,
		},
		{
			name:        "timeout result can be permanent",
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
		},
		{
			name:    "unspecified status is rejected",
			status:  workerv1.TaskResultStatus_TASK_RESULT_STATUS_UNSPECIFIED,
			wantErr: ErrInvalidTaskResult,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := resultFailureRetryable(
				testCase.status,
				testCase.disposition,
			)
			if !errors.Is(err, testCase.wantErr) {
				t.Fatalf("error = %v, want %v", err, testCase.wantErr)
			}
			if got != testCase.want {
				t.Fatalf("retryable = %t, want %t", got, testCase.want)
			}
		})
	}
}

func TestDispatchNextExecutionDoesNotScheduleWithoutIdleWorker(t *testing.T) {
	repo := &fakeExecutionRepository{
		scheduled: newTestScheduledExecution("no-idle", 501),
	}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	h.scheduler.mu.Lock()
	h.worker.state = workerv1.WorkerState_WORKER_STATE_BUSY
	h.scheduler.mu.Unlock()

	err := h.scheduler.DispatchNextExecution(context.Background())
	if !errors.Is(err, ErrNoIdleWorker) {
		t.Fatalf("DispatchNextExecution() error = %v, want ErrNoIdleWorker", err)
	}

	if got := repo.snapshot(); len(got.scheduleInputs) != 0 {
		t.Fatalf("ScheduleNextExecution() calls = %d, want 0", len(got.scheduleInputs))
	}
}

func TestDispatchNextExecutionNoPendingReleasesWorker(t *testing.T) {
	repo := &fakeExecutionRepository{
		scheduleErr: task.ErrNoPendingExecution,
	}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	err := h.scheduler.DispatchNextExecution(context.Background())
	if !errors.Is(err, task.ErrNoPendingExecution) {
		t.Fatalf(
			"DispatchNextExecution() error = %v, want ErrNoPendingExecution",
			err,
		)
	}

	if got := repo.snapshot(); len(got.scheduleInputs) != 1 {
		t.Fatalf("ScheduleNextExecution() calls = %d, want 1", len(got.scheduleInputs))
	}

	got := snapshotWorker(h.scheduler, h.worker)
	if got.state != workerv1.WorkerState_WORKER_STATE_IDLE {
		t.Fatalf("worker state = %v, want IDLE", got.state)
	}
	if got.executionID != "" || got.attemptID != "" || got.fencingToken != 0 {
		t.Fatalf("worker reservation was not fully released: %+v", got)
	}
	if got.hasPendingAck {
		t.Fatal("worker still has pending ACK after no pending execution")
	}
	assertChannelOpen(t, h.worker.done)
}

func TestDispatchNextExecutionAcceptedAckMarksRunning(t *testing.T) {
	execution := newTestScheduledExecution("accepted", 601)
	repo := &fakeExecutionRepository{scheduled: execution}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	resultCh := startDispatchNextExecution(context.Background(), h)
	sent := waitSentAssignment(t, h)

	if sent.TaskId != execution.TaskID ||
		sent.ExecutionId != execution.ID ||
		sent.AttemptId != execution.Attempt.ID ||
		sent.FencingToken != execution.Attempt.FencingToken {
		t.Fatalf("sent assignment does not match scheduled execution: %+v", sent)
	}

	sendAssignmentAck(
		h,
		sent,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)

	if err := waitDispatchResult(t, resultCh); err != nil {
		t.Fatalf("DispatchNextExecution() error = %v, want nil", err)
	}

	gotRepo := repo.snapshot()
	if len(gotRepo.scheduleInputs) != 1 {
		t.Fatalf("ScheduleNextExecution() calls = %d, want 1", len(gotRepo.scheduleInputs))
	}
	if gotRepo.scheduleInputs[0].ActorID != testSchedulerID {
		t.Fatalf(
			"schedule ActorID = %q, want %q",
			gotRepo.scheduleInputs[0].ActorID,
			testSchedulerID,
		)
	}
	if len(gotRepo.markInputs) != 1 {
		t.Fatalf("MarkExecutionRunning() calls = %d, want 1", len(gotRepo.markInputs))
	}

	markInput := gotRepo.markInputs[0]
	if markInput.ExecutionID != execution.ID ||
		markInput.AttemptID != execution.Attempt.ID ||
		markInput.FencingToken != execution.Attempt.FencingToken {
		t.Fatalf("unexpected MarkExecutionRunning input: %+v", markInput)
	}
	if markInput.WorkerID != "worker-test" {
		t.Fatalf("MarkExecutionRunning WorkerID = %q, want worker-test", markInput.WorkerID)
	}
	if markInput.ActorID != testSchedulerID {
		t.Fatalf("MarkExecutionRunning ActorID = %q, want %q", markInput.ActorID, testSchedulerID)
	}
	if markInput.StartedAt.IsZero() {
		t.Fatal("MarkExecutionRunning StartedAt is zero")
	}
	if sent.DeadlineAt == nil || !markInput.DeadlineAt.Equal(sent.DeadlineAt.AsTime()) {
		t.Fatalf(
			"MarkExecutionRunning DeadlineAt = %v, want %v",
			markInput.DeadlineAt,
			sent.DeadlineAt,
		)
	}

	gotWorker := snapshotWorker(h.scheduler, h.worker)
	if gotWorker.state != workerv1.WorkerState_WORKER_STATE_BUSY {
		t.Fatalf("worker state = %v, want BUSY", gotWorker.state)
	}
	if gotWorker.hasPendingAck {
		t.Fatal("pending ACK still exists after accepted ACK was persisted")
	}
	assertChannelOpen(t, h.worker.done)
}

func TestTaskResultWaitsUntilAcceptedAckIsPersisted(t *testing.T) {
	execution := newTestScheduledExecution("ack-barrier", 651)
	markGate := make(chan struct{})
	repo := &fakeExecutionRepository{
		scheduled:       execution,
		markStarted:     make(chan struct{}, 1),
		markGate:        markGate,
		finalizeStarted: make(chan struct{}, 1),
	}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	resultCh := startDispatchNextExecution(context.Background(), h)
	sent := waitSentAssignment(t, h)
	sendAssignmentAck(
		h,
		sent,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)
	waitForTestSignal(t, repo.markStarted, "MarkExecutionRunning call")

	// Result 已进入 stream 缓冲区，但 ACK 处理仍被 markGate 阻塞。
	// handleWorkerStream 不得在这时调用 FinalizeExecutionAttempt。
	sendTaskResult(
		h,
		sent,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
		[]byte("queued result"),
		"",
	)
	if got := repo.snapshot(); len(got.finalizeInputs) != 0 {
		t.Fatalf("FinalizeExecutionAttempt() calls = %d before running persisted, want 0", len(got.finalizeInputs))
	}

	close(markGate)
	if err := waitDispatchResult(t, resultCh); err != nil {
		t.Fatalf("DispatchNextExecution() error = %v, want nil", err)
	}
	waitForTestSignal(t, repo.finalizeStarted, "FinalizeExecutionAttempt call")
	waitForWorkerState(t, h, workerv1.WorkerState_WORKER_STATE_IDLE)
}

func TestTaskResultPersistsBeforeWorkerReturnsIdle(t *testing.T) {
	execution := newTestScheduledExecution("result-success", 701)
	finalizeGate := make(chan struct{})
	repo := &fakeExecutionRepository{
		scheduled:       execution,
		finalizeStarted: make(chan struct{}, 1),
		finalizeGate:    finalizeGate,
	}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	resultCh := startDispatchNextExecution(context.Background(), h)
	sent := waitSentAssignment(t, h)
	sendAssignmentAck(
		h,
		sent,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)
	if err := waitDispatchResult(t, resultCh); err != nil {
		t.Fatalf("DispatchNextExecution() error = %v, want nil", err)
	}

	sendTaskResult(
		h,
		sent,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
		[]byte(`{"result":"ok"}`),
		"",
	)
	waitForTestSignal(t, repo.finalizeStarted, "FinalizeExecutionAttempt call")

	gotWorker := snapshotWorker(h.scheduler, h.worker)
	if gotWorker.state != workerv1.WorkerState_WORKER_STATE_BUSY {
		t.Fatalf("worker state = %v while persistence blocks, want BUSY", gotWorker.state)
	}
	if gotWorker.executionID != execution.ID ||
		gotWorker.attemptID != execution.Attempt.ID ||
		gotWorker.fencingToken != execution.Attempt.FencingToken {
		t.Fatalf("worker assignment changed while persistence blocks: %+v", gotWorker)
	}

	gotRepo := repo.snapshot()
	if len(gotRepo.finalizeInputs) != 1 {
		t.Fatalf("FinalizeExecutionAttempt() calls = %d, want 1", len(gotRepo.finalizeInputs))
	}
	finalizeInput := gotRepo.finalizeInputs[0]
	if finalizeInput.ExecutionID != execution.ID ||
		finalizeInput.AttemptID != execution.Attempt.ID ||
		finalizeInput.FencingToken != execution.Attempt.FencingToken {
		t.Fatalf("unexpected FinalizeExecutionAttempt input: %+v", finalizeInput)
	}
	if finalizeInput.Status != task.StatusSuccess {
		t.Fatalf("FinalizeExecutionAttempt Status = %q, want success", finalizeInput.Status)
	}
	if finalizeInput.WorkerID != "worker-test" {
		t.Fatalf("FinalizeExecutionAttempt WorkerID = %q, want worker-test", finalizeInput.WorkerID)
	}
	if finalizeInput.FinishedAt.IsZero() {
		t.Fatal("FinalizeExecutionAttempt FinishedAt is zero")
	}

	close(finalizeGate)
	waitForWorkerState(t, h, workerv1.WorkerState_WORKER_STATE_IDLE)

	gotWorker = snapshotWorker(h.scheduler, h.worker)
	if gotWorker.executionID != "" ||
		gotWorker.attemptID != "" ||
		gotWorker.fencingToken != 0 ||
		gotWorker.hasPendingAck {
		t.Fatalf("worker was not fully released after result persistence: %+v", gotWorker)
	}
	assertChannelOpen(t, h.worker.done)
}

func TestRetryableTaskResultStillReleasesWorker(t *testing.T) {
	execution := newTestScheduledExecution("result-retry", 751)
	nextDispatchAt := time.Now().UTC().Add(9 * time.Second)
	repo := &fakeExecutionRepository{
		scheduled: execution,
		finalizeResult: &task.FinalizeExecutionAttemptResult{
			ExecutionID:     execution.ID,
			AttemptID:       execution.Attempt.ID,
			AttemptNo:       execution.Attempt.Number,
			AttemptStatus:   task.AttemptStatusFailed,
			ExecutionStatus: task.StatusPending,
			WillRetry:       true,
			NextDispatchAt:  &nextDispatchAt,
		},
	}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	resultCh := startDispatchNextExecution(context.Background(), h)
	sent := waitSentAssignment(t, h)
	sendAssignmentAck(
		h,
		sent,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)
	if err := waitDispatchResult(t, resultCh); err != nil {
		t.Fatalf("DispatchNextExecution() error = %v, want nil", err)
	}

	sendTaskResult(
		h,
		sent,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
		nil,
		"executor failed",
	)
	waitForWorkerState(t, h, workerv1.WorkerState_WORKER_STATE_IDLE)

	gotRepo := repo.snapshot()
	if len(gotRepo.finalizeInputs) != 1 {
		t.Fatalf("FinalizeExecutionAttempt() calls = %d, want 1", len(gotRepo.finalizeInputs))
	}
	if gotRepo.finalizeInputs[0].Status != task.StatusFailed {
		t.Fatalf(
			"FinalizeExecutionAttempt Status = %q, want failed",
			gotRepo.finalizeInputs[0].Status,
		)
	}
	if !gotRepo.finalizeInputs[0].Retryable {
		t.Fatal("FinalizeExecutionAttempt Retryable = false, want true")
	}

	gotWorker := snapshotWorker(h.scheduler, h.worker)
	if gotWorker.executionID != "" ||
		gotWorker.attemptID != "" ||
		gotWorker.fencingToken != 0 ||
		gotWorker.hasPendingAck {
		t.Fatalf("worker was not fully released for retry: %+v", gotWorker)
	}
	assertChannelOpen(t, h.worker.done)
}

func TestNilTaskFinalizationRemovesWorker(t *testing.T) {
	repo := &fakeExecutionRepository{
		scheduled:         newTestScheduledExecution("nil-finalization", 761),
		returnNilFinalize: true,
	}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	resultCh := startDispatchNextExecution(context.Background(), h)
	sent := waitSentAssignment(t, h)
	sendAssignmentAck(
		h,
		sent,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)
	if err := waitDispatchResult(t, resultCh); err != nil {
		t.Fatalf("DispatchNextExecution() error = %v, want nil", err)
	}

	sendTaskResult(
		h,
		sent,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
		[]byte("result"),
		"",
	)
	waitForWorkerRemoval(t, h)

	gotRepo := repo.snapshot()
	if len(gotRepo.finalizeInputs) != 1 {
		t.Fatalf("FinalizeExecutionAttempt() calls = %d, want 1", len(gotRepo.finalizeInputs))
	}
	assertChannelClosed(t, h.worker.done)
}

func TestDispatchNextExecutionMarkFailureClosesWorker(t *testing.T) {
	markErr := errors.New("database unavailable while marking running")
	markGate := make(chan struct{})
	repo := &fakeExecutionRepository{
		scheduled:   newTestScheduledExecution("mark-failure", 801),
		markErr:     markErr,
		markStarted: make(chan struct{}, 1),
		markGate:    markGate,
	}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	resultCh := startDispatchNextExecution(context.Background(), h)
	sent := waitSentAssignment(t, h)
	sendAssignmentAck(
		h,
		sent,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)
	waitForTestSignal(t, repo.markStarted, "MarkExecutionRunning call")

	// Result 已经排在 ACK 后面，但 running 状态仍未成功持久化。
	// 即使 MarkExecutionRunning 最终失败，这个 Result 也不能进入 FinalizeExecutionAttempt。
	sendTaskResult(
		h,
		sent,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
		[]byte("must not be persisted"),
		"",
	)

	// Result 后追加 EOF，确保断言时 handleWorkerStream 已经处理完消息队列。
	h.stream.recvCh <- fakeRecvEvent{err: io.EOF}
	close(markGate)

	err := waitDispatchResult(t, resultCh)
	if !errors.Is(err, markErr) {
		t.Fatalf("DispatchNextExecution() error = %v, want wrapped %v", err, markErr)
	}

	select {
	case <-h.handlerDone:
	case <-time.After(time.Second):
		t.Fatal("handleWorkerStream did not stop")
	}

	gotRepo := repo.snapshot()
	if len(gotRepo.markInputs) != 1 {
		t.Fatalf("MarkExecutionRunning() calls = %d, want 1", len(gotRepo.markInputs))
	}
	if len(gotRepo.finalizeInputs) != 0 {
		t.Fatalf("FinalizeExecutionAttempt() calls = %d, want 0", len(gotRepo.finalizeInputs))
	}
	assertChannelClosed(t, h.worker.done)
}

func TestReplacingWorkerWakesPendingDispatch(t *testing.T) {
	h := newSchedulerTestHarness(t, time.Second)
	assignment := newSchedulerTestAssignment("replacement", 851)

	resultCh := startDispatch(
		context.Background(),
		h,
		assignment,
	)
	_ = waitSentAssignment(t, h)

	// 模拟 etcd 中同一个 Worker key 的地址发生变化。
	// 替换旧连接时必须关闭其 done，立即唤醒正在等待 ACK 的 Dispatch。
	h.scheduler.mu.Lock()
	h.scheduler.closeAndDeleteWorkerLocked(h.workerKey, h.worker)
	h.scheduler.mu.Unlock()

	err := waitDispatchResult(t, resultCh)
	if !errors.Is(err, ErrWorkerDisconnected) {
		t.Fatalf(
			"Dispatch() error = %v, want ErrWorkerDisconnected",
			err,
		)
	}

	assertChannelClosed(t, h.worker.done)
}

func TestTaskResultPersistenceFailureRemovesWorker(t *testing.T) {
	finalizeErr := errors.New("database unavailable while finalizing")
	repo := &fakeExecutionRepository{
		scheduled:   newTestScheduledExecution("complete-failure", 901),
		finalizeErr: finalizeErr,
	}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	resultCh := startDispatchNextExecution(context.Background(), h)
	sent := waitSentAssignment(t, h)
	sendAssignmentAck(
		h,
		sent,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)
	if err := waitDispatchResult(t, resultCh); err != nil {
		t.Fatalf("DispatchNextExecution() error = %v, want nil", err)
	}

	sendTaskResult(
		h,
		sent,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
		nil,
		"executor failed",
	)
	waitForWorkerRemoval(t, h)

	gotRepo := repo.snapshot()
	if len(gotRepo.finalizeInputs) != 1 {
		t.Fatalf("FinalizeExecutionAttempt() calls = %d, want 1", len(gotRepo.finalizeInputs))
	}
	if gotRepo.finalizeInputs[0].Status != task.StatusFailed {
		t.Fatalf(
			"FinalizeExecutionAttempt Status = %q, want failed",
			gotRepo.finalizeInputs[0].Status,
		)
	}
	assertChannelClosed(t, h.worker.done)
}

func newTestScheduledExecution(
	id string,
	fencingToken int64,
) *task.ScheduledExecution {
	return &task.ScheduledExecution{
		ID:                  "execution-" + id,
		TaskID:              "task-" + id,
		Status:              task.StatusScheduled,
		ScheduledAt:         time.Now().UTC(),
		TaskType:            "http",
		TaskPayload:         []byte(`{"url":"https://example.com"}`),
		TimeoutSeconds:      30,
		MaxAttempts:         3,
		RetryBackoffSeconds: 5,
		Attempt: task.ScheduledAttempt{
			ID:           "attempt-" + id,
			Number:       1,
			Status:       task.AttemptStatusScheduled,
			FencingToken: fencingToken,
			CreatedAt:    time.Now().UTC(),
		},
	}
}
