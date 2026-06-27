package worker

import (
	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"time"
)

type Server struct {
	workerv1.UnimplementedWorkerServiceServer
	id string
}

func NewServer(id string) *Server {
	return &Server{id: id}
}

func (s *Server) Connect(stream workerv1.WorkerService_ConnectServer) error {
	var (
		state       = workerv1.WorkerState_WORKER_STATE_IDLE
		currentTask = ""
	)

	recvCh := make(chan *workerv1.SchedulerMessage)
	resultCh := make(chan *workerv1.TaskResult)

	go func() {
		defer close(recvCh)
		for {
			msg, err := stream.Recv()
			if err != nil {
				return
			}
			recvCh <- msg
		}
	}()

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			stream.Send(&workerv1.WorkerMessage{
				WorkerId: s.id,
				Body: &workerv1.WorkerMessage_Heartbeat{
					Heartbeat: &workerv1.HeartBeat{
						CurrentTask: currentTask,
						State:       state,
					},
				},
			})

		case msg, ok := <-recvCh:
			if !ok {
				return nil
			}
			switch body := msg.Body.(type) {
			case *workerv1.SchedulerMessage_Task:
				if state == workerv1.WorkerState_WORKER_STATE_BUSY {
					resultCh <- &workerv1.TaskResult{
						TaskId:  body.Task.TaskId,
						Success: false,
						Output:  make([]byte, 0),
						Error:   "worker_busy",
					}
					continue
				}
				state = workerv1.WorkerState_WORKER_STATE_BUSY
				currentTask = body.Task.TaskId
				go s.run(body.Task, resultCh)
			case *workerv1.SchedulerMessage_Cancel:
				_ = body.Cancel
			}

		case result := <-resultCh:
			state = workerv1.WorkerState_WORKER_STATE_IDLE
			currentTask = ""
			stream.Send(&workerv1.WorkerMessage{
				WorkerId: s.id,
				Body: &workerv1.WorkerMessage_Result{
					Result: result,
				},
			})

		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func (s *Server) run(task *workerv1.Task, resultCh chan *workerv1.TaskResult) {
	resultCh <- &workerv1.TaskResult{
		TaskId:  task.TaskId,
		Success: true,
		Output:  make([]byte, 0),
		Error:   "",
	}
}
