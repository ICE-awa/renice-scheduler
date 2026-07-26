package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"github.com/ICE-awa/renice-scheduler/internal/task"
	"github.com/google/uuid"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type workerConn struct {
	addr  string
	conn  *grpc.ClientConn
	state workerv1.WorkerState

	currentExecutionID  string
	currentAttemptID    string
	currentFencingToken int64

	stream workerStream

	pendingAck chan assignmentAckDelivery
	done       chan struct{}
	closeOnce  sync.Once
}

const defaultAssignmentAckTimeout = 3 * time.Second

var (
	ErrLeaderSessionLost    = errors.New("leader session lost")
	ErrAssignmentRejected   = errors.New("assignment rejected")
	ErrAssignmentAckTimeout = errors.New("assignment ack timeout")
	ErrWorkerDisconnected   = errors.New("worker disconnected")
	ErrInvalidAssignmentAck = errors.New("invalid assignment ack")
	ErrNoIdleWorker         = errors.New("no idle workers")
)

type workerStream interface {
	Send(*workerv1.SchedulerMessage) error
	Recv() (*workerv1.WorkerMessage, error)
}

type assignmentAckDelivery struct {
	ack     *workerv1.AssignmentAck
	handled chan struct{}
}

type Scheduler struct {
	client               *clientv3.Client
	workers              map[string]*workerConn
	mu                   sync.Mutex
	taskRepo             task.ExecutionRepository
	assignmentAckTimeout time.Duration
}

func NewScheduler(endpoints []string, taskRepo task.ExecutionRepository) (*Scheduler, error) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints: endpoints,
	})
	if err != nil {
		return nil, err
	}

	return &Scheduler{
		client:               client,
		workers:              make(map[string]*workerConn),
		taskRepo:             taskRepo,
		assignmentAckTimeout: defaultAssignmentAckTimeout,
	}, nil
}

func (s *Scheduler) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, wc := range s.workers {
		wc.close()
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

/*
循环建立 Session，当旧 Session 过期时重新选举并等待
当父 context cancel 后会退出
*/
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

		slog.Info("waiting as follower")
		if err := election.Campaign(ctx, "scheduler"); err != nil {
			session.Close()

			if ctx.Err() != nil {
				return ctx.Err()
			}

			if errors.Is(err, concurrency.ErrSessionExpired) {
				slog.Warn("session expired, retrying")
				continue
			}

			return err
		}
		slog.Info("elected as leader")

		err = s.runLeader(ctx, session)
		session.Close()

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if errors.Is(err, ErrLeaderSessionLost) {
			slog.Warn("leader session lost, campaigning again")
			continue
		}

		return err
	}
}

/*
持续 watch 已有 workers，并定时发送任务
当父 context cancel 后会停止
*/
func (s *Scheduler) runLeader(
	ctx context.Context,
	session *concurrency.Session,
) error {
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

	defer func() {
		cancel()
		<-watchDone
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
			now := time.Now()

			assignment := &workerv1.TaskAssignment{
				TaskId:       "mock-task",
				ExecutionId:  uuid.NewString(),
				AttemptId:    uuid.NewString(),
				FencingToken: now.UnixNano(),
				TaskType:     "mock",
				Payload:      []byte{},
				DeadlineAt:   timestamppb.New(now.Add(30 * time.Second)),
			}

			if err := s.Dispatch(leaderCtx, assignment); err != nil {
				slog.Warn("failed to dispatch mock assignment",
					slog.String("error", err.Error()),
				)
			}
		}
	}
}

/*
删除所有已有的 workers
*/
func (s *Scheduler) clearWorkers() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, worker := range s.workers {
		worker.close()
		delete(s.workers, key)
	}
}

/*
分发任务，同时记录当前 worker 的任务与状态
*/
func (s *Scheduler) Dispatch(
	ctx context.Context,
	assignment *workerv1.TaskAssignment,
) error {
	if assignment == nil {
		return errors.New("nil assignment")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	ackCh := make(chan assignmentAckDelivery, 1)

	s.mu.Lock()

	wc := s.pickIdleWorker()
	if wc == nil {
		s.mu.Unlock()
		return ErrNoIdleWorker
	}
	if wc.done == nil {
		wc.done = make(chan struct{})
	}

	wc.state = workerv1.WorkerState_WORKER_STATE_BUSY
	wc.currentExecutionID = assignment.ExecutionId
	wc.currentAttemptID = assignment.AttemptId
	wc.currentFencingToken = assignment.FencingToken
	wc.pendingAck = ackCh

	done := wc.done
	s.mu.Unlock()

	err := wc.stream.Send(&workerv1.SchedulerMessage{
		Body: &workerv1.SchedulerMessage_Assignment{
			Assignment: assignment,
		},
	})
	if err != nil {
		s.abandonPendingAssignment(wc, assignment, ackCh)
		return fmt.Errorf("failed to send assignment: %w", err)
	}

	timeout := s.assignmentAckTimeout
	if timeout <= 0 {
		timeout = defaultAssignmentAckTimeout
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case delivery := <-ackCh:
		err, closeWorker := s.completeAssignmentAck(
			wc,
			assignment,
			ackCh,
			delivery.ack,
		)

		close(delivery.handled)

		if closeWorker {
			wc.close()
		}
		return err

	case <-timer.C:
		s.abandonPendingAssignment(wc, assignment, ackCh)
		return ErrAssignmentAckTimeout

	case <-ctx.Done():
		s.abandonPendingAssignment(wc, assignment, ackCh)
		return ctx.Err()

	case <-done:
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

func clearWorkerAssignment(wc *workerConn) {
	wc.state = workerv1.WorkerState_WORKER_STATE_IDLE
	wc.currentExecutionID = ""
	wc.currentAttemptID = ""
	wc.currentFencingToken = 0
	wc.pendingAck = nil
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

/*
选取目前为空闲状态的 worker
*/
func (s *Scheduler) pickIdleWorker() *workerConn {
	for _, wc := range s.workers {
		if wc.state == workerv1.WorkerState_WORKER_STATE_IDLE {
			return wc
		}
	}

	return nil
}

/*
等待 delay 时间段，若 context 先结束则返回 false
*/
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

/*
持续 watch etcd 中的 workers
*/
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

/*
get 当前已有 workers 并创建一个快照，防止旧 wc 影响现有的 workers 快照
*/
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

/*
删除快照中已不存在的 Worker
*/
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
}

/*
同已有的 worker 进行连接，记录至 wc 中
*/
func (s *Scheduler) addWorker(ctx context.Context, key string, addr string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if current, exists := s.workers[key]; exists {
		if current.addr == addr {
			return
		}

		_ = current.conn.Close()
		delete(s.workers, key)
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

	wc := &workerConn{
		addr:   addr,
		conn:   conn,
		stream: stream,
		state:  workerv1.WorkerState_WORKER_STATE_IDLE,
		done:   make(chan struct{}),
	}

	s.workers[key] = wc
	go s.handleWorkerStream(key, wc, stream)
}

/*
接收 Worker 发来的心跳与 Result 并处理
*/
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

			s.mu.Lock()
			wc, exists := s.workers[key]
			matched := exists && wc == worker && workerHasAssignment(wc, result.ExecutionId, result.AttemptId, result.FencingToken)
			resultBeforeAck := matched && wc.pendingAck != nil
			if matched && !resultBeforeAck {
				clearWorkerAssignment(wc)
			}
			s.mu.Unlock()

			if resultBeforeAck {
				slog.Error("received result before assignment ack was handled",
					slog.String("worker_id", msg.WorkerId),
					slog.String("execution_id", result.ExecutionId),
					slog.String("attempt_id", result.AttemptId),
				)
			}

			if !matched {
				slog.Warn("received stale result result",
					slog.String("worker_id", msg.WorkerId),
					slog.String("execution_id", result.ExecutionId),
					slog.String("attempt_id", result.AttemptId),
					slog.Int64("fencing_token", result.FencingToken),
				)
				continue
			}
			slog.Info("task result received",
				slog.String("worker_id", msg.WorkerId),
				slog.String("execution_id", result.ExecutionId),
				slog.String("attempt_id", result.AttemptId),
				slog.Int64("fencing_token", result.FencingToken),
				slog.Any("status", result.Status),
				slog.String("error", result.Error),
			)
		}
	}
}

/*
跟据 key 与 wc 精确删除 worker，防止误删同 key 但不同的 wc
*/
func (s *Scheduler) removeWorker(key string, expected *workerConn) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if wc, exists := s.workers[key]; exists && wc == expected {
		wc.close()
		delete(s.workers, key)
		slog.Info("worker disconnected",
			slog.String("key", key),
		)
	}
}

/*
通过 key 删除 worker
*/
func (s *Scheduler) removeWorkerByKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if wc, exists := s.workers[key]; exists {
		wc.close()
		delete(s.workers, key)
		slog.Info("worker disconnected",
			slog.String("key", key),
		)
	}
}
