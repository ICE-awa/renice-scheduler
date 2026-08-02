package scheduler

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ICE-awa/renice-scheduler/internal/task"
)

func TestMaterializeDueSchedulesDrainsRepository(t *testing.T) {
	t.Parallel()

	repo := &fakeExecutionRepository{
		materializeResults: []*task.MaterializedExecution{
			{
				ScheduleID: "schedule-1", ExecutionID: "execution-1",
				TaskID: "task-1", ScheduledAt: time.Now().UTC(), Created: true,
			},
			{
				ScheduleID: "schedule-2", ExecutionID: "execution-2",
				TaskID: "task-2", ScheduledAt: time.Now().UTC(), Created: true,
			},
		},
	}
	s := &Scheduler{id: testSchedulerID, taskRepo: repo}

	if err := s.materializeDueSchedules(context.Background()); err != nil {
		t.Fatalf("materializeDueSchedules() error = %v", err)
	}

	got := repo.snapshot()
	// 两条计划物化成功后还会再查询一次，收到 ErrNoDueSchedule 才停止。
	if len(got.materializeInputs) != 3 {
		t.Fatalf("MaterializeNextDueSchedule() calls = %d, want 3", len(got.materializeInputs))
	}
	for i, input := range got.materializeInputs {
		if input.Now.IsZero() {
			t.Fatalf("materialize input %d has zero Now", i)
		}
		if input.ActorID != testSchedulerID {
			t.Fatalf("materialize input %d ActorID = %q, want %q", i, input.ActorID, testSchedulerID)
		}
	}
}

func TestMaterializeDueSchedulesReturnsRepositoryError(t *testing.T) {
	t.Parallel()

	repositoryErr := errors.New("database unavailable")
	repo := &fakeExecutionRepository{materializeErr: repositoryErr}
	s := &Scheduler{id: testSchedulerID, taskRepo: repo}

	err := s.materializeDueSchedules(context.Background())
	if !errors.Is(err, repositoryErr) {
		t.Fatalf("materializeDueSchedules() error = %v, want %v", err, repositoryErr)
	}
}

func TestMaterializeDueSchedulesSkipsClosedInvalidSchedule(t *testing.T) {
	t.Parallel()

	repo := &fakeExecutionRepository{
		materializeErrors: []error{
			fmt.Errorf("schedule schedule-invalid: %w", task.ErrInvalidScheduleConfiguration),
		},
		materializeResults: []*task.MaterializedExecution{
			{
				ScheduleID: "schedule-valid", ScheduleType: task.ScheduleTypeCron,
				ExecutionID: "execution-valid", TaskID: "task-valid",
				ScheduledAt: time.Now().UTC(), Created: true,
			},
		},
	}
	s := &Scheduler{id: testSchedulerID, taskRepo: repo}

	if err := s.materializeDueSchedules(context.Background()); err != nil {
		t.Fatalf("materializeDueSchedules() error = %v", err)
	}
	if got := len(repo.snapshot().materializeInputs); got != 3 {
		t.Fatalf("MaterializeNextDueSchedule() calls = %d, want 3", got)
	}
}

func TestRunScheduleLoopStopsWhenLeaderContextIsCancelled(t *testing.T) {
	t.Parallel()

	repo := &fakeExecutionRepository{
		materializeStarted: make(chan struct{}, 1),
	}
	s := &Scheduler{
		id:               testSchedulerID,
		taskRepo:         repo,
		scheduleInterval: time.Hour,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runScheduleLoop(ctx)
	}()

	waitForTestSignal(t, repo.materializeStarted, "schedule loop start")
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runScheduleLoop did not stop after context cancellation")
	}
}
