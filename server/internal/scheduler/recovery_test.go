package scheduler

import (
	"context"
	"testing"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"github.com/ICE-awa/renice-scheduler/internal/task"
)

func TestRecoverExpiredAttemptsDrainsRepository(t *testing.T) {
	t.Parallel()

	repo := &fakeExecutionRepository{
		recoverResults: []*task.RecoveryResult{
			{
				ExecutionID:           "execution-1",
				AttemptID:             "attempt-1",
				AttemptNo:             1,
				PreviousAttemptStatus: task.AttemptStatusScheduled,
				AttemptStatus:         task.AttemptStatusRejected,
				ExecutionStatus:       task.StatusPending,
			},
			{
				ExecutionID:           "execution-2",
				AttemptID:             "attempt-2",
				AttemptNo:             2,
				PreviousAttemptStatus: task.AttemptStatusRunning,
				AttemptStatus:         task.AttemptStatusTimeout,
				ExecutionStatus:       task.StatusTimeout,
			},
		},
	}

	s := &Scheduler{id: testSchedulerID, taskRepo: repo}
	if err := s.recoverExpiredAttempts(context.Background()); err != nil {
		t.Fatalf("recoverExpiredAttempts() error = %v", err)
	}

	got := repo.snapshot()
	// 两条恢复成功后还会再查询一次，收到 ErrNoRecoverableAttempt 才停止。
	if len(got.recoverInputs) != 3 {
		t.Fatalf("RecoverExpiredAttempt() calls = %d, want 3", len(got.recoverInputs))
	}

	for i, input := range got.recoverInputs {
		if input.Now.IsZero() {
			t.Fatalf("recover input %d has zero Now", i)
		}
		if input.ActorID != testSchedulerID {
			t.Fatalf("recover input %d ActorID = %q, want %q", i, input.ActorID, testSchedulerID)
		}
	}
}

func TestRunRecoveryLoopStopsWhenLeaderContextIsCancelled(t *testing.T) {
	t.Parallel()

	repo := &fakeExecutionRepository{
		recoverStarted: make(chan struct{}, 1),
	}
	s := &Scheduler{
		id:               testSchedulerID,
		taskRepo:         repo,
		recoveryInterval: time.Hour,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		s.runRecoveryLoop(ctx)
	}()

	// 等待第一次立即恢复完成，再取消 Leader context。
	waitForTestSignal(t, repo.recoverStarted, "recovery loop start")
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runRecoveryLoop did not stop after context cancellation")
	}
}

func TestStaleTaskResultReleasesMatchingWorker(t *testing.T) {
	testCases := []struct {
		name string
		err  error
	}{
		{name: "attempt state conflict", err: task.ErrAttemptStateConflict},
		{name: "execution state conflict", err: task.ErrExecutionStateConflict},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			repo := &fakeExecutionRepository{
				scheduled:   newTestScheduledExecution("stale-result", 1001),
				finalizeErr: testCase.err,
			}
			h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

			dispatchResult := startDispatchNextExecution(context.Background(), h)
			assignment := waitSentAssignment(t, h)
			sendAssignmentAck(
				h,
				assignment,
				workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
				"",
			)

			if err := waitDispatchResult(t, dispatchResult); err != nil {
				t.Fatalf("DispatchNextExecution() error = %v", err)
			}

			// 模拟 recovery 已经改掉数据库状态后，旧 Worker 才返回结果。
			sendTaskResult(
				h,
				assignment,
				workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
				workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
				[]byte("late result"),
				"",
			)

			waitForWorkerState(t, h, workerv1.WorkerState_WORKER_STATE_IDLE)

			got := repo.snapshot()
			if len(got.finalizeInputs) != 1 {
				t.Fatalf("FinalizeExecutionAttempt() calls = %d, want 1", len(got.finalizeInputs))
			}

			worker := snapshotWorker(h.scheduler, h.worker)
			if worker.executionID != "" || worker.attemptID != "" || worker.fencingToken != 0 {
				t.Fatalf("stale assignment was not cleared: %+v", worker)
			}
			assertChannelOpen(t, h.worker.done)
		})
	}
}

func TestDispatchNextExecutionPersistsAckDeadline(t *testing.T) {
	t.Parallel()

	repo := &fakeExecutionRepository{
		scheduled: newTestScheduledExecution("ack-deadline", 1101),
	}
	h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

	dispatchResult := startDispatchNextExecution(context.Background(), h)
	assignment := waitSentAssignment(t, h)
	sendAssignmentAck(
		h,
		assignment,
		workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
		"",
	)
	if err := waitDispatchResult(t, dispatchResult); err != nil {
		t.Fatalf("DispatchNextExecution() error = %v", err)
	}

	got := repo.snapshot()
	if len(got.scheduleInputs) != 1 {
		t.Fatalf("ScheduleNextExecution() calls = %d, want 1", len(got.scheduleInputs))
	}

	input := got.scheduleInputs[0]
	if input.Now.IsZero() || !input.AckDeadlineAt.After(input.Now) {
		t.Fatalf("invalid ACK deadline input: %+v", input)
	}
}

func TestRecoverExpiredAttemptsRetiresOnlyMatchingRunningWorker(t *testing.T) {
	testCases := []struct {
		name       string
		match      bool
		wantRetire bool
	}{
		{
			name:       "matching timed out attempt retires worker",
			match:      true,
			wantRetire: true,
		},
		{
			name:       "old attempt does not retire worker with new assignment",
			match:      false,
			wantRetire: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			current := newSchedulerTestAssignment("current-running", 1201)

			recoveredExecutionID := current.ExecutionId
			recoveredAttemptID := current.AttemptId
			if !testCase.match {
				recoveredExecutionID = "execution-old"
				recoveredAttemptID = "attempt-old"
			}

			repo := &fakeExecutionRepository{
				recoverResults: []*task.RecoveryResult{
					{
						ExecutionID:           recoveredExecutionID,
						AttemptID:             recoveredAttemptID,
						AttemptNo:             1,
						WorkerID:              "worker-test",
						PreviousAttemptStatus: task.AttemptStatusRunning,
						AttemptStatus:         task.AttemptStatusTimeout,
						ExecutionStatus:       task.StatusPending,
					},
				},
			}
			h := newSchedulerTestHarnessWithRepository(t, time.Second, repo)

			h.scheduler.mu.Lock()
			h.worker.state = workerv1.WorkerState_WORKER_STATE_BUSY
			h.worker.currentExecutionID = current.ExecutionId
			h.worker.currentAttemptID = current.AttemptId
			h.worker.currentFencingToken = current.FencingToken
			h.scheduler.mu.Unlock()

			if err := h.scheduler.recoverExpiredAttempts(context.Background()); err != nil {
				t.Fatalf("recoverExpiredAttempts() error = %v", err)
			}

			if testCase.wantRetire {
				waitForWorkerRemoval(t, h)
				assertChannelClosed(t, h.worker.done)
				return
			}

			h.scheduler.mu.Lock()
			worker, exists := h.scheduler.workers[h.workerKey]
			h.scheduler.mu.Unlock()
			if !exists || worker != h.worker {
				t.Fatal("worker with newer assignment was removed")
			}

			got := snapshotWorker(h.scheduler, h.worker)
			if got.state != workerv1.WorkerState_WORKER_STATE_BUSY ||
				got.executionID != current.ExecutionId ||
				got.attemptID != current.AttemptId ||
				got.fencingToken != current.FencingToken {
				t.Fatalf("current assignment changed: %+v", got)
			}

			assertChannelOpen(t, h.worker.done)
		})
	}
}
