package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"github.com/ICE-awa/renice-scheduler/internal/consts"
	"github.com/google/uuid"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type workerConn struct {
	addr        string
	conn        *grpc.ClientConn
	state       workerv1.WorkerState
	currentTask string
	stream      workerv1.WorkerService_ConnectClient
}

var errLeaderSessionLost = errors.New("leader session lost")

type Scheduler struct {
	client  *clientv3.Client
	workers map[string]*workerConn
	mu      sync.Mutex
}

func NewScheduler(endpoints []string) (*Scheduler, error) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints: endpoints,
	})
	if err != nil {
		return nil, err
	}

	return &Scheduler{
		client:  client,
		workers: make(map[string]*workerConn),
	}, nil
}

func (s *Scheduler) Close() {
	s.mu.Lock()
	for _, wc := range s.workers {
		wc.conn.Close()
	}
	s.mu.Unlock()
	s.client.Close()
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

		if errors.Is(err, errLeaderSessionLost) {
			slog.Warn("leader session lost, campaigning again")
			continue
		}

		return err
	}
}

func (s *Scheduler) runLeader(ctx context.Context, session *concurrency.Session) error {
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

	mockTask := &workerv1.Task{
		TaskId:  "mock" + uuid.NewString(),
		Type:    "mock",
		Payload: make([]byte, 0),
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-leaderCtx.Done():
			if ctx.Err() == nil {
				return errLeaderSessionLost
			}
			return ctx.Err()

		case <-ticker.C:
			if err := s.Dispatch(leaderCtx, mockTask); err != nil {
				slog.Warn("failed to dispatch mock task",
					slog.String("err", err.Error()),
				)
			}
		}
	}
}

func (s *Scheduler) clearWorkers() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, worker := range s.workers {
		_ = worker.conn.Close()
		delete(s.workers, key)
	}
}

func (s *Scheduler) Dispatch(ctx context.Context, task *workerv1.Task) error {
	s.mu.Lock()
	wc := s.pickIdleWorker(ctx)
	if wc == nil {
		s.mu.Unlock()
		return consts.ErrNoIdleWorker
	}

	wc.state = workerv1.WorkerState_WORKER_STATE_BUSY
	wc.currentTask = task.TaskId
	s.mu.Unlock()

	err := wc.stream.Send(&workerv1.SchedulerMessage{
		Body: &workerv1.SchedulerMessage_Task{Task: task},
	})
	if err != nil {
		s.mu.Lock()
		wc.state = workerv1.WorkerState_WORKER_STATE_IDLE
		s.mu.Unlock()
		return err
	}

	return nil
}

func (s *Scheduler) pickIdleWorker(ctx context.Context) *workerConn {
	for _, wc := range s.workers {
		if wc.state == workerv1.WorkerState_WORKER_STATE_IDLE {
			return wc
		}
	}

	return nil
}

func (s *Scheduler) watchWorkers(ctx context.Context) {
	resp, err := s.client.Get(ctx, "/workers/", clientv3.WithPrefix())
	if err != nil {
		slog.Warn("failed to get existing workers",
			slog.String("err", err.Error()),
		)
	} else {
		for _, kv := range resp.Kvs {
			s.addWorker(ctx, string(kv.Key), string(kv.Value))
		}
	}

	watchCh := s.client.Watch(ctx, "/workers/", clientv3.WithPrefix())
	for resp := range watchCh {
		for _, event := range resp.Events {
			key := string(event.Kv.Key)
			switch event.Type {
			case mvccpb.PUT:
				s.addWorker(ctx, key, string(event.Kv.Value))
			case mvccpb.DELETE:
				s.removeWorkerByKey(key)
			}
		}
	}
}

func (s *Scheduler) addWorker(ctx context.Context, key string, addr string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.workers[key]; exists {
		return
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

	s.workers[key] = &workerConn{addr: addr, conn: conn, stream: stream, state: workerv1.WorkerState_WORKER_STATE_IDLE}
	slog.Info("worker connected",
		slog.String("key", key),
	)

	go s.handleWorkerStream(key, s.workers[key], stream)
}

func (s *Scheduler) handleWorkerStream(key string, worker *workerConn, stream workerv1.WorkerService_ConnectClient) {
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
			slog.Info("[heartbeat]",
				slog.String("worker_id", msg.WorkerId),
				slog.Any("state", body.Heartbeat.State),
				slog.String("task_id", body.Heartbeat.CurrentTask),
			)
		case *workerv1.WorkerMessage_Result:
			s.mu.Lock()
			wc, exists := s.workers[key]
			if exists {
				if body.Result.Status == workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED &&
					wc.currentTask == body.Result.TaskId {
					wc.state = workerv1.WorkerState_WORKER_STATE_IDLE
					wc.currentTask = ""
				}
			}
			s.mu.Unlock()
			slog.Info("[result]",
				slog.String("worker_id", msg.WorkerId),
				slog.String("task_id", body.Result.TaskId),
				slog.Bool("success", body.Result.Success),
			)
		}
	}
}

func (s *Scheduler) removeWorker(key string, expected *workerConn) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if wc, exists := s.workers[key]; exists && wc == expected {
		wc.conn.Close()
		delete(s.workers, key)
		slog.Info("worker disconnected",
			slog.String("key", key),
		)
	}
}

func (s *Scheduler) removeWorkerByKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if wc, exists := s.workers[key]; exists {
		wc.conn.Close()
		delete(s.workers, key)
		slog.Info("worker disconnected",
			slog.String("key", key),
		)
	}
}
