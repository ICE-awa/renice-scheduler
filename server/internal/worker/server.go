package worker

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	sharedmetrics "github.com/ICE-awa/renice-scheduler/shared/metrics"
)

const (
	rejectAssignmentRequired  = "assignment_required"
	rejectTaskIDRequired      = "task_id_required"
	rejectExecutionIDRequired = "execution_id_required"
	rejectAttemptIDRequired   = "attempt_id_required"
	rejectFencingTokenInvalid = "fencing_token_required"
	rejectTaskTypeRequired    = "task_type_required"
	rejectDeadlineRequired    = "deadline_required"
	rejectDeadlineInvalid     = "deadline_invalid"
	rejectDeadlineExpired     = "deadline_expired"
	rejectWorkerBusy          = "worker_busy"
)

type Server struct {
	workerv1.UnimplementedWorkerServiceServer
	id       string
	executor Executor
	metrics  *sharedmetrics.WorkerMetrics

	stateMu             sync.RWMutex
	registered          bool
	activeSchedulerConn int
}

type recvEvent struct {
	msg *workerv1.SchedulerMessage
	err error
}

type executionEvent struct {
	assignment *workerv1.TaskAssignment
	result     *workerv1.TaskResult
}

func NewServer(id string) *Server {
	return &Server{
		id:       id,
		executor: ExecutorFunc(defaultExecute),
	}
}

func NewServerWithExecutor(id string, executor Executor) *Server {
	return NewServerWithExecutorAndMetrics(id, executor, nil)
}

func NewServerWithExecutorAndMetrics(
	id string,
	executor Executor,
	workerMetrics *sharedmetrics.WorkerMetrics,
) *Server {
	return &Server{
		id:       id,
		executor: executor,
		metrics:  workerMetrics,
	}
}

func (s *Server) Connect(stream workerv1.WorkerService_ConnectServer) error {
	s.schedulerConnected()
	defer s.schedulerDisconnected()

	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	var current *workerv1.TaskAssignment

	recvCh := make(chan recvEvent)
	resultCh := make(chan executionEvent)

	go receiveSchedulerMessages(ctx, stream, recvCh)

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := stream.Send(s.newHeartbeat(current)); err != nil {
				return err
			}

		case event, ok := <-recvCh:
			if !ok {
				return nil
			}

			if event.err != nil {
				if errors.Is(event.err, io.EOF) {
					return nil
				}
				return event.err
			}

			switch body := event.msg.Body.(type) {
			case *workerv1.SchedulerMessage_Assignment:
				assignment := body.Assignment
				if reason := validateAssignment(assignment, time.Now()); reason != "" {
					if err := s.sendAssignmentAck(
						stream,
						assignment,
						workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_REJECTED,
						reason,
					); err != nil {
						return err
					}
					continue
				}

				if current != nil {
					if err := s.sendAssignmentAck(
						stream,
						assignment,
						workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_REJECTED,
						rejectWorkerBusy,
					); err != nil {
						return err
					}
					continue
				}

				if err := s.sendAssignmentAck(
					stream,
					assignment,
					workerv1.AssignmentAckStatus_ASSIGNMENT_ACK_STATUS_ACCEPTED,
					"",
				); err != nil {
					return err
				}

				current = assignment

				go func(assignment *workerv1.TaskAssignment) {
					result := s.executeAssignment(ctx, assignment)

					select {
					case resultCh <- executionEvent{
						assignment: assignment,
						result:     result,
					}:

					case <-ctx.Done():
					}
				}(assignment)
			}

		case event := <-resultCh:
			if !sameAssignment(current, event.assignment) {
				continue
			}

			current = nil

			if err := stream.Send(&workerv1.WorkerMessage{
				WorkerId: s.id,
				Body: &workerv1.WorkerMessage_Result{
					Result: event.result,
				},
			}); err != nil {
				return err
			}

		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *Server) schedulerConnected() {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	s.activeSchedulerConn++
	if s.metrics != nil {
		s.metrics.SetSchedulerConnected(true)
	}
}

func (s *Server) schedulerDisconnected() {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if s.activeSchedulerConn > 0 {
		s.activeSchedulerConn--
	}
	if s.metrics != nil {
		s.metrics.SetSchedulerConnected(s.activeSchedulerConn > 0)
	}
}

func (s *Server) SetRegistered(registered bool) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	s.registered = registered
}

func (s *Server) Ready() bool {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()

	return s.registered && s.activeSchedulerConn > 0
}

func receiveSchedulerMessages(
	ctx context.Context,
	stream workerv1.WorkerService_ConnectServer,
	recvCh chan<- recvEvent,
) {
	defer close(recvCh)

	for {
		msg, err := stream.Recv()

		select {
		case recvCh <- recvEvent{
			msg: msg,
			err: err,
		}:

		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

func (s *Server) sendAssignmentAck(
	stream workerv1.WorkerService_ConnectServer,
	assignment *workerv1.TaskAssignment,
	status workerv1.AssignmentAckStatus,
	reason string,
) error {
	ack := &workerv1.AssignmentAck{
		Status: status,
		Reason: reason,
	}

	if assignment != nil {
		ack.ExecutionId = assignment.ExecutionId
		ack.AttemptId = assignment.AttemptId
		ack.FencingToken = assignment.FencingToken
	}

	return stream.Send(&workerv1.WorkerMessage{
		WorkerId: s.id,
		Body: &workerv1.WorkerMessage_Ack{
			Ack: ack,
		},
	})
}

func (s *Server) newHeartbeat(current *workerv1.TaskAssignment) *workerv1.WorkerMessage {
	heartbeat := &workerv1.HeartBeat{
		State: workerv1.WorkerState_WORKER_STATE_IDLE,
	}

	if current != nil {
		heartbeat.State = workerv1.WorkerState_WORKER_STATE_BUSY
		heartbeat.CurrentExecutionId = current.ExecutionId
		heartbeat.CurrentAttemptId = current.AttemptId
		heartbeat.CurrentFencingToken = current.FencingToken
	}

	return &workerv1.WorkerMessage{
		WorkerId: s.id,
		Body: &workerv1.WorkerMessage_Heartbeat{
			Heartbeat: heartbeat,
		},
	}
}

func (s *Server) executeAssignment(
	ctx context.Context,
	assignment *workerv1.TaskAssignment,
) (result *workerv1.TaskResult) {
	startedAt := time.Now()
	defer func() {
		if s.metrics != nil {
			s.metrics.ObserveTask(
				workerTaskOutcome(result),
				time.Since(startedAt),
			)
		}
	}()

	executionCtx, cancel := context.WithDeadline(
		ctx,
		assignment.DeadlineAt.AsTime(),
	)
	defer cancel()

	result = s.executor.Execute(executionCtx, assignment)

	if result == nil {
		result = &workerv1.TaskResult{
			Status:             workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			Error:              "executor returned nil result",
			FailureDisposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
		}
	}

	result.ExecutionId = assignment.ExecutionId
	result.AttemptId = assignment.AttemptId
	result.FencingToken = assignment.FencingToken

	if errors.Is(executionCtx.Err(), context.DeadlineExceeded) {
		result.Status = workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT
		result.Error = context.DeadlineExceeded.Error()
		result.FailureDisposition =
			workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE
		return result
	}

	if result.Status == workerv1.TaskResultStatus_TASK_RESULT_STATUS_UNSPECIFIED {
		result.Status = workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED
		result.FailureDisposition =
			workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT
		if result.Error == "" {
			result.Error = "executor returned unspecified status"
		}
	}

	switch result.Status {
	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT:
		if result.FailureDisposition !=
			workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE &&
			result.FailureDisposition !=
				workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT {
			result.FailureDisposition =
				workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT
		}

	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_CANCELLED:
		result.FailureDisposition =
			workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED

	default:
		result.Status = workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED
		result.FailureDisposition =
			workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT
		if result.Error == "" {
			result.Error = "executor returned invalid status"
		}
	}

	return result
}

func workerTaskOutcome(result *workerv1.TaskResult) string {
	if result == nil {
		return sharedmetrics.WorkerTaskOutcomeFailed
	}

	switch result.Status {
	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED:
		return sharedmetrics.WorkerTaskOutcomeCompleted
	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT:
		return sharedmetrics.WorkerTaskOutcomeTimeout
	case workerv1.TaskResultStatus_TASK_RESULT_STATUS_CANCELLED:
		return sharedmetrics.WorkerTaskOutcomeCancelled
	default:
		return sharedmetrics.WorkerTaskOutcomeFailed
	}
}

func validateAssignment(
	assignment *workerv1.TaskAssignment,
	now time.Time,
) string {
	if assignment == nil {
		return rejectAssignmentRequired
	}
	if assignment.TaskId == "" {
		return rejectTaskIDRequired
	}
	if assignment.ExecutionId == "" {
		return rejectExecutionIDRequired
	}
	if assignment.AttemptId == "" {
		return rejectAttemptIDRequired
	}
	if assignment.FencingToken <= 0 {
		return rejectFencingTokenInvalid
	}
	if assignment.TaskType == "" {
		return rejectTaskTypeRequired
	}
	if assignment.DeadlineAt == nil {
		return rejectDeadlineRequired
	}
	if err := assignment.DeadlineAt.CheckValid(); err != nil {
		return rejectDeadlineInvalid
	}
	if !assignment.DeadlineAt.AsTime().After(now) {
		return rejectDeadlineExpired
	}

	return ""
}

func sameAssignment(
	left *workerv1.TaskAssignment,
	right *workerv1.TaskAssignment,
) bool {
	if left == nil || right == nil {
		return false
	}

	return left.ExecutionId == right.ExecutionId &&
		left.AttemptId == right.AttemptId &&
		left.FencingToken == right.FencingToken
}
