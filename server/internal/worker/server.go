package worker

import (
	"context"
	"errors"
	"io"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
)

type Server struct {
	workerv1.UnimplementedWorkerServiceServer
	id string
}

type recvEvent struct {
	msg *workerv1.SchedulerMessage
	err error
}

func NewServer(id string) *Server {
	return &Server{id: id}
}

func (s *Server) Connect(stream workerv1.WorkerService_ConnectServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	state := workerv1.WorkerState_WORKER_STATE_IDLE
	currentTask := ""

	recvCh := make(chan recvEvent)
	resultCh := make(chan *workerv1.TaskResult)

	go func() {
		defer close(recvCh)
		for {
			msg, err := stream.Recv()
			select {
			case recvCh <- recvEvent{msg, err}:

			case <-ctx.Done():
				return

			}

			if err != nil {
				return
			}
		}
	}()

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := stream.Send(&workerv1.WorkerMessage{
				WorkerId: s.id,
				Body: &workerv1.WorkerMessage_Heartbeat{
					Heartbeat: &workerv1.HeartBeat{
						CurrentTask: currentTask,
						State:       state,
					},
				},
			}); err != nil {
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
			case *workerv1.SchedulerMessage_Task:
				if state == workerv1.WorkerState_WORKER_STATE_BUSY {
					if err := stream.Send(&workerv1.WorkerMessage{
						WorkerId: s.id,
						Body: &workerv1.WorkerMessage_Result{
							Result: &workerv1.TaskResult{
								TaskId:  body.Task.TaskId,
								Success: false,
								Error:   "worker_busy",
								Status:  workerv1.TaskResultStatus_TASK_RESULT_STATUS_REJECTED,
							},
						},
					}); err != nil {
						return err
					}
					continue
				}
				state = workerv1.WorkerState_WORKER_STATE_BUSY
				currentTask = body.Task.TaskId
				go func(task *workerv1.Task) {
					result := s.run(ctx, task)

					select {
					case resultCh <- result:
					case <-ctx.Done():
					}
				}(body.Task)
			case *workerv1.SchedulerMessage_Cancel:
				_ = body.Cancel
			}

		case result := <-resultCh:
			state = workerv1.WorkerState_WORKER_STATE_IDLE
			currentTask = ""
			if err := stream.Send(&workerv1.WorkerMessage{
				WorkerId: s.id,
				Body: &workerv1.WorkerMessage_Result{
					Result: result,
				},
			}); err != nil {
				return err
			}

		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func (s *Server) run(ctx context.Context, task *workerv1.Task) *workerv1.TaskResult {
	return &workerv1.TaskResult{
		TaskId:  task.TaskId,
		Success: true,
		Output:  make([]byte, 0),
		Error:   "",
		Status:  workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
	}
}
