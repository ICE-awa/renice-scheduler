package task

import "time"

const ScheduleTypeOnce = "once"

type CreateOnceScheduleInput struct {
	TaskID string
	RunAt  time.Time
}

type ScheduleRecord struct {
	ID              string
	TaskID          string
	ScheduleType    string
	CronExpression  *string
	RunAt           *time.Time
	Timezone        string
	NextRunAt       *time.Time
	LastTriggeredAt *time.Time
	Enabled         bool
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type MaterializeNextDueScheduleInput struct {
	Now     time.Time
	ActorID string
}

type MaterializedExecution struct {
	ScheduleID  string
	ExecutionID string
	TaskID      string
	ScheduledAt time.Time
	CreatedAt   time.Time
	Created     bool
}
