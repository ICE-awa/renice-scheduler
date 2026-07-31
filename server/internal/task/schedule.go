package task

import (
	"fmt"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode/utf8"

	"github.com/robfig/cron/v3"
)

const (
	ScheduleTypeOnce         = "once"
	ScheduleTypeCron         = "cron"
	DefaultScheduleTimezone  = "Asia/Shanghai"
	maxCronExpressionBytes   = 256
	maxScheduleTimezoneBytes = 128
)

var standardCronParser = cron.NewParser(
	cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow,
)

type CreateOnceScheduleInput struct {
	TaskID string
	RunAt  time.Time
}

type CreateCronScheduleInput struct {
	TaskID         string
	CronExpression string
	Timezone       string
	NextRunAt      time.Time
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
	ScheduleID   string
	ScheduleType string
	ExecutionID  string
	TaskID       string
	ScheduledAt  time.Time
	NextRunAt    *time.Time
	CreatedAt    time.Time
	Created      bool
}

func normalizeCronExpression(expression string) string {
	return strings.Join(strings.Fields(expression), " ")
}

// nextCronRun 使用独立的 IANA 时区解释标准五字段 Cron，并统一返回 UTC 时间。
func nextCronRun(
	expression string,
	timezone string,
	after time.Time,
) (time.Time, error) {
	expression = normalizeCronExpression(expression)
	if expression == "" {
		return time.Time{}, invalidScheduleConfiguration("cron_expression is required")
	}
	if !utf8.ValidString(expression) || len(expression) > maxCronExpressionBytes {
		return time.Time{}, invalidScheduleConfiguration(
			fmt.Sprintf("cron_expression must be valid UTF-8 and at most %d bytes", maxCronExpressionBytes),
		)
	}
	if len(strings.Fields(expression)) != 5 {
		return time.Time{}, invalidScheduleConfiguration(
			"cron_expression must contain exactly five fields",
		)
	}
	if timezone == "Local" {
		return time.Time{}, invalidScheduleConfiguration("timezone must not be Local")
	}
	if !utf8.ValidString(timezone) || len(timezone) > maxScheduleTimezoneBytes {
		return time.Time{}, invalidScheduleConfiguration(
			fmt.Sprintf("timezone must be valid UTF-8 and at most %d bytes", maxScheduleTimezoneBytes),
		)
	}

	_, err := time.LoadLocation(timezone)
	if err != nil {
		return time.Time{}, invalidScheduleConfiguration(
			fmt.Sprintf("invalid timezone %q", timezone),
		)
	}

	schedule, err := standardCronParser.Parse("CRON_TZ=" + timezone + " " + expression)
	if err != nil {
		return time.Time{}, invalidScheduleConfiguration(
			fmt.Sprintf("invalid five-field cron_expression: %v", err),
		)
	}

	next := schedule.Next(after)
	if next.IsZero() || !next.After(after) {
		return time.Time{}, invalidScheduleConfiguration(
			"cron_expression has no future occurrence",
		)
	}
	return next.UTC(), nil
}

func invalidScheduleConfiguration(message string) error {
	return fmt.Errorf("%w: %s", ErrInvalidScheduleConfiguration, message)
}
