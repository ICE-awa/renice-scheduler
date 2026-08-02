package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"github.com/ICE-awa/renice-scheduler/internal/task"
	sharedmetrics "github.com/ICE-awa/renice-scheduler/shared/metrics"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type workerConn struct {
	id   string
	addr string
	ctx  context.Context
	conn *grpc.ClientConn

	state workerv1.WorkerState

	currentExecutionID  string
	currentAttemptID    string
	currentFencingToken int64

	stream workerStream

	pendingAck chan assignmentAckDelivery
	done       chan struct{}
	closeOnce  sync.Once
}

const (
	defaultEtcdDialTimeout      = 5 * time.Second
	defaultAssignmentAckTimeout = 3 * time.Second
	defaultResultPersistTimeout = 5 * time.Second
	defaultRecoveryTimeout      = 5 * time.Second
	defaultRecoveryInterval     = time.Second
	defaultScheduleTimeout      = 5 * time.Second
	defaultScheduleInterval     = time.Second
)

var (
	ErrSchedulerIDRequired       = errors.New("scheduler id is required")
	ErrLeaderSessionLost         = errors.New("leader session lost")
	ErrAssignmentRejected        = errors.New("assignment rejected")
	ErrAssignmentAckTimeout      = errors.New("assignment ack timeout")
	ErrWorkerDisconnected        = errors.New("worker disconnected")
	ErrInvalidAssignmentAck      = errors.New("invalid assignment ack")
	ErrInvalidTaskResult         = errors.New("invalid task result")
	ErrNoIdleWorker              = errors.New("no idle workers")
	ErrTaskRepositoryUnavailable = errors.New("task repository unavailable")
)

func normalizeSchedulerID(id string) (string, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", ErrSchedulerIDRequired
	}
	return id, nil
}

type workerStream interface {
	Send(*workerv1.SchedulerMessage) error
	Recv() (*workerv1.WorkerMessage, error)
}

type assignmentAckDelivery struct {
	ack     *workerv1.AssignmentAck
	handled chan struct{}
}

type Scheduler struct {
	id                   string
	client               *clientv3.Client
	workers              map[string]*workerConn
	mu                   sync.Mutex
	taskRepo             task.ExecutionRepository
	assignmentAckTimeout time.Duration
	recoveryInterval     time.Duration
	scheduleInterval     time.Duration
	metrics              *sharedmetrics.SchedulerMetrics
}

func NewScheduler(
	id string,
	endpoints []string,
	taskRepo task.ExecutionRepository,
) (*Scheduler, error) {
	return NewSchedulerWithMetrics(id, endpoints, taskRepo, nil)
}

func NewSchedulerWithMetrics(
	id string,
	endpoints []string,
	taskRepo task.ExecutionRepository,
	schedulerMetrics *sharedmetrics.SchedulerMetrics,
) (*Scheduler, error) {
	var err error
	id, err = normalizeSchedulerID(id)
	if err != nil {
		return nil, err
	}

	client, err := clientv3.New(clientv3.Config{
		Endpoints:        endpoints,
		DialTimeout:      defaultEtcdDialTimeout,
		RejectOldCluster: true,
	})
	if err != nil {
		return nil, err
	}

	return &Scheduler{
		id:                   id,
		client:               client,
		workers:              make(map[string]*workerConn),
		taskRepo:             taskRepo,
		assignmentAckTimeout: defaultAssignmentAckTimeout,
		recoveryInterval:     defaultRecoveryInterval,
		scheduleInterval:     defaultScheduleInterval,
		metrics:              schedulerMetrics,
	}, nil
}

func (s *Scheduler) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, wc := range s.workers {
		wc.close()
	}
	if s.metrics != nil {
		s.metrics.SetRegisteredWorkers(0)
		s.metrics.SetLeader(false)
	}
	_ = s.client.Close()
}

func (wc *workerConn) close() {
	wc.closeOnce.Do(func() {
		if wc.done != nil {
			close(wc.done)
		}
		if wc.conn != nil {
			_ = wc.conn.Close()
		}
	})
}

func (s *Scheduler) Run(ctx context.Context) error {
	for {
		session, err := concurrency.NewSession(
			s.client,
			concurrency.WithTTL(5),
		)
		if err != nil {
			return err
		}

		election := concurrency.NewElection(
			session,
			"/election/scheduler",
		)

		slog.Info("waiting as follower",
			slog.String("scheduler_id", s.id),
		)
		if err := election.Campaign(ctx, s.id); err != nil {
			session.Close()

			if ctx.Err() != nil {
				return ctx.Err()
			}

			if errors.Is(err, concurrency.ErrSessionExpired) {
				slog.Warn("session expired, retrying",
					slog.String("scheduler_id", s.id),
				)
				continue
			}

			return err
		}
		slog.Info("elected as leader",
			slog.String("scheduler_id", s.id),
		)

		err = s.runLeader(ctx, session)
		session.Close()

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if errors.Is(err, ErrLeaderSessionLost) {
			slog.Warn("leader session lost, campaigning again",
				slog.String("scheduler_id", s.id),
			)
			continue
		}

		return err
	}
}

func (s *Scheduler) runLeader(
	ctx context.Context,
	session *concurrency.Session,
) error {
	if s.metrics != nil {
		s.metrics.SetLeader(true)
	}

	leaderCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		select {
		case <-session.Done():
			cancel()
		case <-leaderCtx.Done():
		}
	}()

	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		s.watchWorkers(leaderCtx)
	}()

	recoveryDone := make(chan struct{})
	go func() {
		defer close(recoveryDone)
		s.runRecoveryLoop(leaderCtx)
	}()

	scheduleDone := make(chan struct{})
	go func() {
		defer close(scheduleDone)
		s.runScheduleLoop(leaderCtx)
	}()

	defer func() {
		if s.metrics != nil {
			s.metrics.SetLeader(false)
		}
		cancel()
		<-watchDone
		<-recoveryDone
		<-scheduleDone
		s.clearWorkers()
	}()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-leaderCtx.Done():
			if ctx.Err() == nil {
				return ErrLeaderSessionLost
			}
			return ctx.Err()

		case <-ticker.C:
			s.dispatchAvailableExecutions(leaderCtx)
		}
	}
}

func (s *Scheduler) runScheduleLoop(ctx context.Context) {
	if s.taskRepo == nil {
		<-ctx.Done()
		return
	}

	interval := s.scheduleInterval
	if interval <= 0 {
		interval = defaultScheduleInterval
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if err := s.materializeDueSchedules(ctx); err != nil && ctx.Err() == nil {
			slog.Error("failed to materialize due schedules",
				slog.String("error", err.Error()),
			)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Scheduler) materializeDueSchedules(ctx context.Context) error {
	for {
		queryCtx, cancel := context.WithTimeout(ctx, defaultScheduleTimeout)
		result, err := s.taskRepo.MaterializeNextDueSchedule(
			queryCtx,
			task.MaterializeNextDueScheduleInput{
				Now:     time.Now().UTC(),
				ActorID: s.id,
			},
		)
		cancel()

		if errors.Is(err, task.ErrNoDueSchedule) {
			return nil
		}
		if errors.Is(err, task.ErrTaskNotFound) ||
			errors.Is(err, task.ErrTaskUnavailable) ||
			errors.Is(err, task.ErrInvalidScheduleConfiguration) {
			slog.Warn("due schedule closed without execution",
				slog.String("error", err.Error()),
			)
			continue
		}
		if err != nil {
			return err
		}
		if result == nil {
			return errors.New("repository returned nil materialized execution")
		}

		slog.Info("scheduled execution materialized",
			slog.String("schedule_id", result.ScheduleID),
			slog.String("schedule_type", result.ScheduleType),
			slog.String("execution_id", result.ExecutionID),
			slog.String("task_id", result.TaskID),
			slog.Time("scheduled_at", result.ScheduledAt),
			slog.Any("next_run_at", result.NextRunAt),
			slog.Bool("created", result.Created),
		)
	}
}

func (s *Scheduler) runRecoveryLoop(ctx context.Context) {
	if s.taskRepo == nil {
		<-ctx.Done()
		return
	}

	interval := s.recoveryInterval
	if interval <= 0 {
		interval = defaultRecoveryInterval
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if err := s.recoverExpiredAttempts(ctx); err != nil && ctx.Err() == nil {
			slog.Error("failed to recover expired attempts",
				slog.String("error", err.Error()),
			)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Scheduler) recoverExpiredAttempts(ctx context.Context) error {
	for {
		queryCtx, cancel := context.WithTimeout(ctx, defaultRecoveryTimeout)

		result, err := s.taskRepo.RecoverExpiredAttempt(
			queryCtx,
			task.RecoverExpiredAttemptInput{
				Now:     time.Now().UTC(),
				ActorID: s.id,
			},
		)
		cancel()

		if errors.Is(err, task.ErrNoRecoverableAttempt) {
			return nil
		}
		if err != nil {
			if s.metrics != nil && ctx.Err() == nil {
				s.metrics.RecordRecovery(
					sharedmetrics.RecoveryReasonUnknown,
					sharedmetrics.RecoveryOutcomeError,
				)
			}
			return err
		}
		if result == nil {
			if s.metrics != nil {
				s.metrics.RecordRecovery(
					sharedmetrics.RecoveryReasonUnknown,
					sharedmetrics.RecoveryOutcomeError,
				)
			}
			return errors.New("repository returned nil recovery result")
		}

		if s.metrics != nil {
			s.metrics.RecordRecovery(
				recoveryReason(result),
				recoveryOutcome(result),
			)
		}

		workerRetired := s.retireRecoveredWorker(result)

		slog.Warn("expired execution attempt recovered",
			slog.String("execution_id", result.ExecutionID),
			slog.String("attempt_id", result.AttemptID),
			slog.Int("attempt_no", result.AttemptNo),
			slog.String("from_status", string(result.PreviousAttemptStatus)),
			slog.String("to_status", string(result.AttemptStatus)),
			slog.String("execution_status", string(result.ExecutionStatus)),
			slog.Bool("worker_retired", workerRetired),
			slog.Any("next_dispatch_at", result.NextDispatchAt),
		)
	}
}

func recoveryReason(result *task.RecoveryResult) string {
	switch result.PreviousAttemptStatus {
	case task.AttemptStatusScheduled:
		return sharedmetrics.RecoveryReasonAckTimeout
	case task.AttemptStatusRunning:
		return sharedmetrics.RecoveryReasonExecutionTimeout
	default:
		return sharedmetrics.RecoveryReasonUnknown
	}
}

func recoveryOutcome(result *task.RecoveryResult) string {
	if result.NextDispatchAt != nil {
		return sharedmetrics.RecoveryOutcomeRetryScheduled
	}
	return sharedmetrics.RecoveryOutcomeTerminal
}

func (s *Scheduler) retireRecoveredWorker(result *task.RecoveryResult) bool {
	if result == nil ||
		result.PreviousAttemptStatus != task.AttemptStatusRunning ||
		result.WorkerID == "" {
		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for key, worker := range s.workers {
		if worker == nil ||
			worker.id != result.WorkerID ||
			worker.currentExecutionID != result.ExecutionID ||
			worker.currentAttemptID != result.AttemptID {
			continue
		}

		s.closeAndDeleteWorkerLocked(key, worker)
		return true
	}

	return false
}

func (s *Scheduler) dispatchAvailableExecutions(ctx context.Context) {
	for {
		err := s.DispatchNextExecution(ctx)
		if err == nil {
			continue
		}

		if errors.Is(err, ErrNoIdleWorker) ||
			errors.Is(err, task.ErrNoPendingExecution) ||
			errors.Is(err, context.Canceled) {
			return
		}

		slog.Warn("failed to dispatch next execution",
			slog.String("error", err.Error()),
		)
		return
	}
}

func (s *Scheduler) DispatchNextExecution(ctx context.Context) error {
	if s.taskRepo == nil {
		return ErrTaskRepositoryUnavailable
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	worker, err := s.reserveIdleWorker()
	if err != nil {
		return err
	}

	ackTimeout := s.assignmentAckTimeout
	if ackTimeout <= 0 {
		ackTimeout = defaultAssignmentAckTimeout
	}

	now := time.Now().UTC()
	ackDeadlineAt := now.Add(ackTimeout)

	execution, err := s.taskRepo.ScheduleNextExecution(
		ctx,
		task.ScheduleNextExecutionInput{
			Now:           now,
			AckDeadlineAt: ackDeadlineAt,
			ActorID:       s.id,
		},
	)
	if err != nil {
		s.releaseWorkerReservation(worker)
		return err
	}

	deadlineAt := time.Now().UTC().Add(
		time.Duration(execution.TimeoutSeconds) * time.Second,
	)

	assignment := &workerv1.TaskAssignment{
		TaskId:       execution.TaskID,
		ExecutionId:  execution.ID,
		AttemptId:    execution.Attempt.ID,
		FencingToken: execution.Attempt.FencingToken,
		TaskType:     execution.TaskType,
		Payload:      execution.TaskPayload,
		DeadlineAt:   timestamppb.New(deadlineAt),
	}

	err = s.dispatchReserved(
		ctx,
		worker,
		assignment,
		execution.Attempt.AckDeadlineAt,
		func() error {
			startedAt := time.Now().UTC()

			return s.taskRepo.MarkExecutionRunning(
				ctx,
				task.MarkExecutionRunningInput{
					ExecutionID:  execution.ID,
					AttemptID:    execution.Attempt.ID,
					FencingToken: execution.Attempt.FencingToken,
					WorkerID:     worker.id,
					StartedAt:    startedAt,
					DeadlineAt:   deadlineAt,
					ActorID:      s.id,
				},
			)
		},
	)
	if s.metrics != nil {
		s.metrics.RecordDispatch(dispatchOutcome(err))
	}
	return err
}

func dispatchOutcome(err error) string {
	switch {
	case err == nil:
		return sharedmetrics.DispatchOutcomeAccepted
	case errors.Is(err, ErrAssignmentRejected):
		return sharedmetrics.DispatchOutcomeRejected
	case errors.Is(err, ErrAssignmentAckTimeout):
		return sharedmetrics.DispatchOutcomeAckTimeout
	case errors.Is(err, ErrWorkerDisconnected):
		return sharedmetrics.DispatchOutcomeWorkerDisconnected
	case errors.Is(err, context.Canceled):
		return sharedmetrics.DispatchOutcomeCanceled
	default:
		return sharedmetrics.DispatchOutcomeError
	}
}

func (s *Scheduler) clearWorkers() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, worker := range s.workers {
		worker.close()
		delete(s.workers, key)
	}
	s.updateRegisteredWorkersMetricLocked()
}

func (s *Scheduler) Dispatch(
	ctx context.Context,
	assignment *workerv1.TaskAssignment,
) error {
	worker, err := s.reserveIdleWorker()
	if err != nil {
		return err
	}

	return s.dispatchReserved(ctx, worker, assignment, time.Time{}, nil)
}

func (s *Scheduler) dispatchReserved(
	ctx context.Context,
	worker *workerConn,
	assignment *workerv1.TaskAssignment,
	ackDeadlineAt time.Time,
	onAccepted func() error,
) error {
	if assignment == nil {
		s.releaseWorkerReservation(worker)
		return errors.New("nil assignment")
	}
	if err := ctx.Err(); err != nil {
		s.releaseWorkerReservation(worker)
		return err
	}

	ackCh := make(chan assignmentAckDelivery, 1)

	s.mu.Lock()

	if worker.done == nil {
		worker.done = make(chan struct{})
	}
	done := worker.done

	select {
	case <-done:
		s.mu.Unlock()
		return ErrWorkerDisconnected
	default:
	}

	if worker.state != workerv1.WorkerState_WORKER_STATE_BUSY ||
		worker.currentExecutionID != "" ||
		worker.currentAttemptID != "" ||
		worker.pendingAck != nil {
		s.mu.Unlock()
		s.releaseWorkerReservation(worker)
		return ErrWorkerDisconnected
	}

	worker.currentExecutionID = assignment.ExecutionId
	worker.currentAttemptID = assignment.AttemptId
	worker.currentFencingToken = assignment.FencingToken
	worker.pendingAck = ackCh

	s.mu.Unlock()

	if err := worker.stream.Send(&workerv1.SchedulerMessage{
		Body: &workerv1.SchedulerMessage_Assignment{
			Assignment: assignment,
		},
	}); err != nil {
		s.abandonPendingAssignment(worker, assignment, ackCh)
		return fmt.Errorf("failed to send assignment: %w", err)
	}

	waitDuration := s.assignmentAckTimeout
	if waitDuration <= 0 {
		waitDuration = defaultAssignmentAckTimeout
	}

	if !ackDeadlineAt.IsZero() {
		waitDuration = time.Until(ackDeadlineAt)
	}

	if waitDuration <= 0 {
		s.abandonPendingAssignment(worker, assignment, ackCh)
		return ErrAssignmentAckTimeout
	}

	timer := time.NewTimer(waitDuration)
	defer timer.Stop()

	select {
	case delivery := <-ackCh:
		ackErr, closeWorker := s.completeAssignmentAck(
			worker,
			assignment,
			ackCh,
			delivery.ack,
		)

		if ackErr == nil && onAccepted != nil {
			if err := onAccepted(); err != nil {
				ackErr = fmt.Errorf("failed to persist accepted assignment: %w", err)
				closeWorker = true
			}
		}

		if closeWorker {
			worker.close()
		}
		close(delivery.handled)

		return ackErr

	case <-timer.C:
		s.abandonPendingAssignment(worker, assignment, ackCh)
		return ErrAssignmentAckTimeout

	case <-ctx.Done():
		s.abandonPendingAssignment(worker, assignment, ackCh)
		return ctx.Err()

	case <-done:
		s.abandonPendingAssignment(worker, assignment, ackCh)
		return ErrWorkerDisconnected
	}
}

func workerHasAssignment(
	wc *workerConn,
	executionId string,
	attemptId string,
	fencingToken int64,
) bool {
	return wc.currentExecutionID == executionId &&
		wc.currentAttemptID == attemptId &&
		wc.currentFencingToken == fencingToken
}

func workerIsClosed(worker *workerConn) bool {
	if worker == nil {
		return true
	}
	if worker.done == nil {
		return false
	}

	select {
	case <-worker.done:
		return true
	default:
		return false
	}
}

func clearWorkerAssignment(wc *workerConn) {
	wc.state = workerv1.WorkerState_WORKER_STATE_IDLE
	wc.currentExecutionID = ""
	wc.currentAttemptID = ""
	wc.currentFencingToken = 0
	wc.pendingAck = nil
}

func resultStatusToExecutionStatus(
	status workerv1.TaskResultStatus,
) (task.Status, error) {
	switch status {
	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED:
		return task.StatusSuccess, nil
	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED:
		return task.StatusFailed, nil
	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT:
		return task.StatusTimeout, nil
	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_CANCELLED:
		return task.StatusCancelled, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidTaskResult, status.String())
	}
}

func resultFailureRetryable(
	status workerv1.TaskResultStatus,
	disposition workerv1.FailureDisposition,
) (bool, error) {
	switch status {
	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_CANCELLED:
		if disposition != workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED {
			return false, fmt.Errorf(
				"%w: status %q cannot have failure disposition %q",
				ErrInvalidTaskResult,
				status.String(),
				disposition.String(),
			)
		}
		return false, nil

	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT:
		switch disposition {
		case workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE:
			return true, nil
		case workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT:
			return false, nil
		default:
			return false, fmt.Errorf(
				"%w: status %q requires a valid failure disposition, got %q",
				ErrInvalidTaskResult,
				status.String(),
				disposition.String(),
			)
		}

	default:
		return false, fmt.Errorf(
			"%w: %q",
			ErrInvalidTaskResult,
			status.String(),
		)
	}
}

func (s *Scheduler) finalizeExecutionAttemptFromResult(
	worker *workerConn,
	result *workerv1.TaskResult,
) (*task.FinalizeExecutionAttemptResult, error) {
	if s.taskRepo == nil {
		return nil, ErrTaskRepositoryUnavailable
	}
	if result == nil {
		return nil, fmt.Errorf("%w: result is nil", ErrInvalidTaskResult)
	}

	status, err := resultStatusToExecutionStatus(result.Status)
	if err != nil {
		return nil, err
	}
	retryable, err := resultFailureRetryable(
		result.Status,
		result.FailureDisposition,
	)
	if err != nil {
		return nil, err
	}

	parentCtx := worker.ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	ctx, cancel := context.WithTimeout(parentCtx, defaultResultPersistTimeout)
	defer cancel()

	return s.taskRepo.FinalizeExecutionAttempt(
		ctx,
		task.FinalizeExecutionAttemptInput{
			ExecutionID:  result.ExecutionId,
			AttemptID:    result.AttemptId,
			FencingToken: result.FencingToken,
			Status:       status,
			Retryable:    retryable,
			Output:       result.Output,
			ErrorMessage: result.Error,
			FinishedAt:   time.Now().UTC(),
			WorkerID:     worker.id,
		},
	)
}

func (s *Scheduler) matchWorkerResult(
	key string,
	expected *workerConn,
	result *workerv1.TaskResult,
) (matched bool, resultBeforeAck bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	worker, exists := s.workers[key]
	matched = exists &&
		worker == expected &&
		!workerIsClosed(worker) &&
		workerHasAssignment(
			worker,
			result.ExecutionId,
			result.AttemptId,
			result.FencingToken,
		)

	return matched, matched && worker.pendingAck != nil
}

func (s *Scheduler) releaseCompletedWorker(
	key string,
	expected *workerConn,
	result *workerv1.TaskResult,
) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	worker, exists := s.workers[key]
	if !exists ||
		worker != expected ||
		!workerHasAssignment(
			worker,
			result.ExecutionId,
			result.AttemptId,
			result.FencingToken,
		) {
		return false
	}

	if workerIsClosed(worker) {
		return false
	}

	clearWorkerAssignment(worker)
	return true
}

func (s *Scheduler) completeAssignmentAck(
	wc *workerConn,
	assignment *workerv1.TaskAssignment,
	ackCh chan assignmentAckDelivery,
	ack *workerv1.AssignmentAck,
) (err error, closeWorker bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if ack == nil ||
		wc.pendingAck != ackCh ||
		!workerHasAssignment(wc, assignment.ExecutionId, assignment.AttemptId, assignment.FencingToken) {
		return ErrInvalidAssignmentAck, true
	}

	wc.pendingAck = nil

	switch ack.Status {
	case workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED:
		return nil, false
	case workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_REJECTED:
		clearWorkerAssignment(wc)
		if ack.Reason == "" {
			return ErrAssignmentRejected, false
		}
		return fmt.Errorf(
			"%w: %s",
			ErrAssignmentRejected,
			ack.Reason,
		), false
	default:
		return ErrInvalidAssignmentAck, true
	}
}

func (s *Scheduler) abandonPendingAssignment(
	wc *workerConn,
	assignment *workerv1.TaskAssignment,
	ackCh chan assignmentAckDelivery,
) {
	s.mu.Lock()

	if wc.pendingAck == ackCh && workerHasAssignment(wc, assignment.ExecutionId, assignment.AttemptId, assignment.FencingToken) {
		wc.pendingAck = nil
	}
	s.mu.Unlock()

	wc.close()
}

func (s *Scheduler) deliverAssignmentAck(
	key string,
	expected *workerConn,
	ack *workerv1.AssignmentAck,
) bool {
	if ack == nil {
		return false
	}
	s.mu.Lock()
	wc, exists := s.workers[key]
	matched := exists &&
		wc == expected &&
		wc.pendingAck != nil &&
		workerHasAssignment(wc, ack.ExecutionId, ack.AttemptId, ack.FencingToken)

	if !matched {
		s.mu.Unlock()
		return false
	}

	ackCh := wc.pendingAck
	done := wc.done
	s.mu.Unlock()

	delivery := assignmentAckDelivery{
		ack:     ack,
		handled: make(chan struct{}),
	}

	select {
	case ackCh <- delivery:
	case <-done:
		return false
	}

	select {
	case <-delivery.handled:
		return true
	case <-done:
		return false
	}
}

func (s *Scheduler) reserveIdleWorker() (*workerConn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, worker := range s.workers {
		if worker.state != workerv1.WorkerState_WORKER_STATE_IDLE {
			continue
		}

		if worker.done == nil {
			worker.done = make(chan struct{})
		}

		select {
		case <-worker.done:
			continue
		default:
		}

		worker.state = workerv1.WorkerState_WORKER_STATE_BUSY
		return worker, nil
	}

	return nil, ErrNoIdleWorker
}

func (s *Scheduler) releaseWorkerReservation(worker *workerConn) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if worker.done != nil {
		select {
		case <-worker.done:
			return
		default:
		}
	}

	if worker.state == workerv1.WorkerState_WORKER_STATE_BUSY &&
		worker.currentExecutionID == "" &&
		worker.currentAttemptID == "" &&
		worker.currentFencingToken == 0 &&
		worker.pendingAck == nil {
		worker.state = workerv1.WorkerState_WORKER_STATE_IDLE
	}
}

func waitRetry(ctx context.Context, delay time.Duration) bool {
	ticker := time.NewTicker(delay)
	defer ticker.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-ticker.C:
		return true
	}
}

func (s *Scheduler) watchWorkers(ctx context.Context) {
	for {
		revision, err := s.syncWorkers(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Warn("failed to sync workers",
				slog.String("error", err.Error()),
			)
			if !waitRetry(ctx, time.Second) {
				return
			}
			continue
		}

		watchCh := s.client.Watch(
			ctx,
			"/workers/",
			clientv3.WithPrefix(),
			clientv3.WithRev(revision+1),
		)

		retryWithBackoff := true

		for watchResp := range watchCh {
			if watchResp.Canceled {
				if ctx.Err() != nil {
					return
				}

				slog.Warn("worker watch cancelled, resyncing",
					slog.Int64("compact_revision", watchResp.CompactRevision),
					slog.String("error", watchResp.Err().Error()),
				)

				if watchResp.CompactRevision != 0 {
					retryWithBackoff = false
				}
				break
			}

			for _, event := range watchResp.Events {
				key := string(event.Kv.Key)
				switch event.Type {
				case mvccpb.PUT:
					s.addWorker(ctx, key, string(event.Kv.Value))
				case mvccpb.DELETE:
					s.removeWorkerByKey(key)
				}
			}
		}
		if ctx.Err() != nil {
			return
		}
		if retryWithBackoff && !waitRetry(ctx, time.Second) {
			return
		}
	}
}

func (s *Scheduler) syncWorkers(ctx context.Context) (int64, error) {
	resp, err := s.client.Get(
		ctx,
		"/workers/",
		clientv3.WithPrefix(),
	)
	if err != nil {
		return 0, err
	}

	snapshot := make(map[string]struct{}, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		key := string(kv.Key)
		snapshot[key] = struct{}{}
		s.addWorker(ctx, key, string(kv.Value))
	}

	s.removeWorkerFromSnapshot(snapshot)
	return resp.Header.Revision, nil
}

func (s *Scheduler) removeWorkerFromSnapshot(snapshot map[string]struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, worker := range s.workers {
		if _, exists := snapshot[key]; exists {
			continue
		}

		worker.close()
		delete(s.workers, key)
	}
	s.updateRegisteredWorkersMetricLocked()
}

func (s *Scheduler) closeAndDeleteWorkerLocked(
	key string,
	worker *workerConn,
) {
	if worker != nil {
		worker.close()
	}
	delete(s.workers, key)
	s.updateRegisteredWorkersMetricLocked()
}

func (s *Scheduler) updateRegisteredWorkersMetricLocked() {
	if s.metrics != nil {
		s.metrics.SetRegisteredWorkers(len(s.workers))
	}
}

func (s *Scheduler) addWorker(ctx context.Context, key string, addr string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if current, exists := s.workers[key]; exists {
		if current.addr == addr {
			return
		}

		s.closeAndDeleteWorkerLocked(key, current)
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		slog.Error("failed to dial worker",
			slog.String("key", key),
			slog.String("addr", addr),
			slog.String("err", err.Error()),
		)
		return
	}

	client := workerv1.NewWorkerServiceClient(conn)
	stream, err := client.Connect(ctx)
	if err != nil {
		slog.Error("failed to connect to worker",
			slog.String("key", key),
			slog.String("addr", addr),
			slog.String("err", err.Error()),
		)
		conn.Close()
		return
	}

	workerID := strings.TrimPrefix(key, "/workers/")

	wc := &workerConn{
		id:     workerID,
		addr:   addr,
		ctx:    ctx,
		conn:   conn,
		stream: stream,
		state:  workerv1.WorkerState_WORKER_STATE_IDLE,
		done:   make(chan struct{}),
	}

	s.workers[key] = wc
	s.updateRegisteredWorkersMetricLocked()
	go s.handleWorkerStream(key, wc, stream)
}

func (s *Scheduler) handleWorkerStream(
	key string,
	worker *workerConn,
	stream workerStream,
) {
	for {
		msg, err := stream.Recv()
		if err != nil {
			slog.Info("worker stream closed",
				slog.String("key", key),
				slog.String("error", err.Error()),
			)
			s.removeWorker(key, worker)
			return
		}

		if msg == nil {
			slog.Warn("received nil worker message",
				slog.String("key", key),
			)
			s.removeWorker(key, worker)
			return
		}

		switch body := msg.Body.(type) {
		case *workerv1.WorkerMessage_Heartbeat:
			heartbeat := body.Heartbeat
			if heartbeat == nil {
				slog.Warn("received empty worker heartbeat",
					slog.String("key", key),
				)
				continue
			}
			slog.Info("worker heartbeat",
				slog.String("worker_id", msg.WorkerId),
				slog.Any("state", heartbeat.State),
				slog.String("execution_id", heartbeat.CurrentExecutionId),
				slog.String("attempt_id", heartbeat.CurrentAttemptId),
				slog.Int64("fencing_token", heartbeat.CurrentFencingToken),
			)

		case *workerv1.WorkerMessage_Ack:
			ack := body.Ack
			if ack == nil {
				slog.Warn("received empty assignment ack",
					slog.String("key", key),
				)
				continue
			}

			if !s.deliverAssignmentAck(key, worker, ack) {
				slog.Warn("received stale assignment ack",
					slog.String("worker_id", msg.WorkerId),
					slog.String("execution_id", ack.ExecutionId),
					slog.String("attempt_id", ack.AttemptId),
					slog.Int64("fencing_token", ack.FencingToken),
				)
				continue
			}
			slog.Info("assignment ack",
				slog.String("worker_id", msg.WorkerId),
				slog.String("execution_id", ack.ExecutionId),
				slog.String("attempt_id", ack.AttemptId),
				slog.Int64("fencing_token", ack.FencingToken),
				slog.Any("status", ack.Status),
				slog.String("reason", ack.Reason),
			)

		case *workerv1.WorkerMessage_Result:
			result := body.Result
			if result == nil {
				slog.Warn("received empty task result",
					slog.String("key", key),
				)
				continue
			}

			matched, resultBeforeAck := s.matchWorkerResult(key, worker, result)
			if !matched {
				slog.Warn("received stale task result",
					slog.String("worker_id", msg.WorkerId),
					slog.String("execution_id", result.ExecutionId),
					slog.String("attempt_id", result.AttemptId),
					slog.Int64("fencing_token", result.FencingToken),
				)
				continue
			}

			if resultBeforeAck {
				slog.Error("received result before assignment ack was persisted",
					slog.String("worker_id", msg.WorkerId),
					slog.String("execution_id", result.ExecutionId),
					slog.String("attempt_id", result.AttemptId),
					slog.Int64("fencing_token", result.FencingToken),
				)
				s.removeWorker(key, worker)
				return
			}

			finalization, err := s.finalizeExecutionAttemptFromResult(worker, result)
			if err != nil {
				if errors.Is(err, task.ErrAttemptStateConflict) ||
					errors.Is(err, task.ErrExecutionStateConflict) {
					released := s.releaseCompletedWorker(key, worker, result)

					slog.Warn("stale task result rejected",
						slog.String("worker_id", worker.id),
						slog.String("execution_id", result.ExecutionId),
						slog.String("attempt_id", result.AttemptId),
						slog.Int64("fencing_token", result.FencingToken),
						slog.Bool("worker_released", released),
						slog.String("error", err.Error()),
					)

					if released {
						continue
					}

					return
				}

				slog.Error("failed to persist task result",
					slog.String("worker_id", worker.id),
					slog.String("execution_id", result.ExecutionId),
					slog.String("attempt_id", result.AttemptId),
					slog.Int64("fencing_token", result.FencingToken),
					slog.String("error", err.Error()),
				)

				s.removeWorker(key, worker)
				return
			}
			if finalization == nil {
				slog.Error("repository returned nil task finalization",
					slog.String("worker_id", worker.id),
					slog.String("execution_id", result.ExecutionId),
					slog.String("attempt_id", result.AttemptId),
				)

				s.removeWorker(key, worker)
				return
			}

			if !s.releaseCompletedWorker(key, worker, result) {
				slog.Warn("task result persisted after worker was replaced or disconnected",
					slog.String("worker_id", worker.id),
					slog.String("execution_id", result.ExecutionId),
					slog.String("attempt_id", result.AttemptId),
				)
				return
			}

			slog.Info("task result persisted",
				slog.String("worker_id", worker.id),
				slog.String("execution_id", result.ExecutionId),
				slog.String("attempt_id", result.AttemptId),
				slog.Int64("fencing_token", result.FencingToken),
				slog.String("reported_status", result.Status.String()),
				slog.String("failure_disposition", result.FailureDisposition.String()),
				slog.String("attempt_status", string(finalization.AttemptStatus)),
				slog.String("execution_status", string(finalization.ExecutionStatus)),
				slog.Bool("will_retry", finalization.WillRetry),
				slog.Any("next_dispatch_at", finalization.NextDispatchAt),
			)
		}
	}
}

func (s *Scheduler) removeWorker(key string, expected *workerConn) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if wc, exists := s.workers[key]; exists && wc == expected {
		wc.close()
		delete(s.workers, key)
		s.updateRegisteredWorkersMetricLocked()
		slog.Info("worker disconnected",
			slog.String("key", key),
		)
	}
}

func (s *Scheduler) removeWorkerByKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if wc, exists := s.workers[key]; exists {
		wc.close()
		delete(s.workers, key)
		s.updateRegisteredWorkersMetricLocked()
		slog.Info("worker disconnected",
			slog.String("key", key),
		)
	}
}
