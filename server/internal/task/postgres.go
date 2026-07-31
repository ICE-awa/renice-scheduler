package task

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type TaskRepository struct {
	pool *pgxpool.Pool
}

func NewTaskRepository(pool *pgxpool.Pool) *TaskRepository {
	return &TaskRepository{pool}
}

func (r *TaskRepository) CreateTask(
	ctx context.Context,
	input CreateTaskInput,
) (*TaskRecord, error) {
	record := &TaskRecord{}

	err := r.pool.QueryRow(ctx, `
INSERT INTO tasks (
	id, name, description, task_type, payload,
	timeout_seconds, max_attempts, retry_backoff_seconds, enabled
) VALUES (
	$1, $2, $3, $4, $5::jsonb,
	$6, $7, $8, $9
)
RETURNING
	id, name, description, task_type, payload,
	timeout_seconds, max_attempts, retry_backoff_seconds,
	enabled, archived_at, created_at, updated_at
	`,
		uuid.NewString(),
		input.Name,
		input.Description,
		input.TaskType,
		input.Payload,
		input.TimeoutSeconds,
		input.MaxAttempts,
		input.RetryBackoffSeconds,
		input.Enabled,
	).Scan(
		&record.ID,
		&record.Name,
		&record.Description,
		&record.TaskType,
		&record.Payload,
		&record.TimeoutSeconds,
		&record.MaxAttempts,
		&record.RetryBackoffSeconds,
		&record.Enabled,
		&record.ArchivedAt,
		&record.CreatedAt,
		&record.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create task: %w", err)
	}

	return record, nil
}

func (r *TaskRepository) CreateOnceSchedule(
	ctx context.Context,
	input CreateOnceScheduleInput,
) (*ScheduleRecord, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to begin create schedule transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var enabled bool
	var archivedAt *time.Time
	err = tx.QueryRow(ctx, `
SELECT enabled, archived_at
FROM tasks
WHERE id = $1
FOR SHARE
	`, input.TaskID).Scan(&enabled, &archivedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query task for schedule: %w", err)
	}
	if !enabled || archivedAt != nil {
		return nil, ErrTaskUnavailable
	}

	record := &ScheduleRecord{}
	err = tx.QueryRow(ctx, `
INSERT INTO task_schedules (
	id, task_id, schedule_type, run_at, next_run_at
) VALUES (
	$1, $2, 'once', $3, $3
)
RETURNING
	id, task_id, schedule_type, cron_expression, run_at,
	timezone, next_run_at, last_triggered_at, enabled,
	created_at, updated_at
	`, uuid.NewString(), input.TaskID, input.RunAt).Scan(
		&record.ID,
		&record.TaskID,
		&record.ScheduleType,
		&record.CronExpression,
		&record.RunAt,
		&record.Timezone,
		&record.NextRunAt,
		&record.LastTriggeredAt,
		&record.Enabled,
		&record.CreatedAt,
		&record.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create once schedule: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit create schedule transaction: %w", err)
	}
	return record, nil
}

func (r *TaskRepository) CreateCronSchedule(
	ctx context.Context,
	input CreateCronScheduleInput,
) (*ScheduleRecord, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to begin create cron schedule transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var enabled bool
	var archivedAt *time.Time
	err = tx.QueryRow(ctx, `
SELECT enabled, archived_at
FROM tasks
WHERE id = $1
FOR SHARE
	`, input.TaskID).Scan(&enabled, &archivedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query task for cron schedule: %w", err)
	}
	if !enabled || archivedAt != nil {
		return nil, ErrTaskUnavailable
	}

	record := &ScheduleRecord{}
	err = tx.QueryRow(ctx, `
INSERT INTO task_schedules (
	id, task_id, schedule_type, cron_expression,
	timezone, next_run_at
) VALUES (
	$1, $2, 'cron', $3,
	$4, $5
)
RETURNING
	id, task_id, schedule_type, cron_expression, run_at,
	timezone, next_run_at, last_triggered_at, enabled,
	created_at, updated_at
	`,
		uuid.NewString(),
		input.TaskID,
		input.CronExpression,
		input.Timezone,
		input.NextRunAt,
	).Scan(
		&record.ID,
		&record.TaskID,
		&record.ScheduleType,
		&record.CronExpression,
		&record.RunAt,
		&record.Timezone,
		&record.NextRunAt,
		&record.LastTriggeredAt,
		&record.Enabled,
		&record.CreatedAt,
		&record.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create cron schedule: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit create cron schedule transaction: %w", err)
	}
	return record, nil
}

func (r *TaskRepository) CreateManualExecution(
	ctx context.Context,
	input CreateManualExecutionInput,
) (*ExecutionRecord, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 幂等重放返回第一次请求的结果，不再受任务后续禁用或归档影响。
	execution := &ExecutionRecord{}
	var status string
	err = tx.QueryRow(ctx, `
SELECT
	id, task_id, idempotency_key,
	status, scheduled_at, created_at
FROM executions
WHERE trigger_type = 'manual'
	AND idempotency_key = $1
`, input.IdempotencyKey).Scan(
		&execution.ID, &execution.TaskID, &execution.IdempotencyKey,
		&status, &execution.ScheduledAt, &execution.CreatedAt,
	)
	if err == nil {
		if execution.TaskID != input.TaskID {
			return nil, ErrIdempotencyConflict
		}

		execution.Status = Status(status)
		execution.Created = false
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("failed to commit transaction: %w", err)
		}
		return execution, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("failed to query existing execution: %w", err)
	}

	// 只有首次创建 execution 时，才检查任务是否存在且当前可用。
	var taskType string
	var payload []byte
	var timeoutSeconds int
	var maxAttempts int
	var retryBackoffSeconds int
	var enabled bool
	var archivedAt *time.Time

	err = tx.QueryRow(ctx, `
SELECT
	task_type,
	payload,
	timeout_seconds,
	max_attempts,
	retry_backoff_seconds,
	enabled,
	archived_at
FROM tasks
WHERE id = $1
FOR SHARE
`, input.TaskID).Scan(
		&taskType,
		&payload,
		&timeoutSeconds,
		&maxAttempts,
		&retryBackoffSeconds,
		&enabled,
		&archivedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query: %w", err)
	}
	if !enabled || archivedAt != nil {
		return nil, ErrTaskUnavailable
	}

	created := true

	err = tx.QueryRow(ctx, `
INSERT INTO executions (
    id, task_id, idempotency_key, 
    trigger_type, status, scheduled_at, next_dispatch_at,
    task_type, task_payload, timeout_seconds, max_attempts, retry_backoff_seconds
) VALUES (
    $1, $2, $3,
    'manual', 'pending', $4, $4,
    $5, $6, $7, $8, $9
) ON CONFLICT (trigger_type, idempotency_key) DO NOTHING
RETURNING
	id, task_id, idempotency_key,
	status, scheduled_at, created_at
	`,
		uuid.NewString(), input.TaskID, input.IdempotencyKey, input.ScheduledAt,
		taskType, payload, timeoutSeconds, maxAttempts, retryBackoffSeconds).Scan(
		&execution.ID, &execution.TaskID, &execution.IdempotencyKey,
		&status, &execution.ScheduledAt, &execution.CreatedAt,
	)

	// 并发请求可能同时在前置查询中未命中；冲突方在这里读取胜出方的结果。
	if errors.Is(err, pgx.ErrNoRows) {
		created = false

		err = tx.QueryRow(ctx, `
SELECT
	id, task_id, idempotency_key,
	status, scheduled_at, created_at
FROM executions
WHERE trigger_type = 'manual'
	AND idempotency_key = $1
		`, input.IdempotencyKey).Scan(
			&execution.ID, &execution.TaskID, &execution.IdempotencyKey,
			&status, &execution.ScheduledAt, &execution.CreatedAt,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query: %w", err)
	}

	execution.Status = Status(status)
	execution.Created = created

	// 如果已经被其他 Task 占用，则不能把别人的 execution 错误的返回
	if execution.TaskID != input.TaskID {
		return nil, ErrIdempotencyConflict
	}

	// 如果是新创建的 execution，则记录 execution events
	if created {
		_, err = tx.Exec(ctx, `
INSERT INTO execution_events(
	execution_id, entity_type, event_type, from_status, to_status,
	actor_type, actor_id, message
) VALUES (
    $1, 'execution', 'execution_created', NULL, 'pending',
	'api', NULLIF($2, ''), 'manual execution created'
)
		`, execution.ID, input.ActorID)
		if err != nil {
			return nil, fmt.Errorf("failed to insert execution event: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return execution, nil
}

func (r *TaskRepository) GetExecutionDetail(
	ctx context.Context,
	executionID string,
) (*ExecutionDetail, error) {
	// REPEATABLE READ 会让 execution、attempts 和 events 三次查询共享同一快照，
	// 避免查询过程中 Worker 恰好更新状态而返回一条互相矛盾的时间线。
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to begin execution detail transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	detail := &ExecutionDetail{}
	var status string

	err = tx.QueryRow(ctx, `
SELECT
	id, task_id, schedule_id, idempotency_key, trigger_type, status,
	scheduled_at, next_dispatch_at, task_type,
	timeout_seconds, max_attempts, retry_backoff_seconds,
	started_at, finished_at, created_at, updated_at
FROM executions
WHERE id = $1
	`, executionID).Scan(
		&detail.ID,
		&detail.TaskID,
		&detail.ScheduleID,
		&detail.IdempotencyKey,
		&detail.TriggerType,
		&status,
		&detail.ScheduledAt,
		&detail.NextDispatchAt,
		&detail.TaskType,
		&detail.TimeoutSeconds,
		&detail.MaxAttempts,
		&detail.RetryBackoffSeconds,
		&detail.StartedAt,
		&detail.FinishedAt,
		&detail.CreatedAt,
		&detail.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrExecutionNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query execution detail: %w", err)
	}
	detail.Status = Status(status)

	attemptRows, err := tx.Query(ctx, `
SELECT
	id, execution_id, attempt_no, worker_id, status, fencing_token,
	ack_deadline_at, deadline_at, started_at, finished_at,
	output, error_message, created_at, updated_at
FROM execution_attempts
WHERE execution_id = $1
ORDER BY attempt_no
	`, executionID)
	if err != nil {
		return nil, fmt.Errorf("failed to query execution attempts: %w", err)
	}

	for attemptRows.Next() {
		var attempt ExecutionAttemptRecord
		var attemptStatus string

		if err := attemptRows.Scan(
			&attempt.ID,
			&attempt.ExecutionID,
			&attempt.AttemptNo,
			&attempt.WorkerID,
			&attemptStatus,
			&attempt.FencingToken,
			&attempt.AckDeadlineAt,
			&attempt.DeadlineAt,
			&attempt.StartedAt,
			&attempt.FinishedAt,
			&attempt.Output,
			&attempt.ErrorMessage,
			&attempt.CreatedAt,
			&attempt.UpdatedAt,
		); err != nil {
			attemptRows.Close()
			return nil, fmt.Errorf("failed to scan execution attempt: %w", err)
		}

		attempt.Status = AttemptStatus(attemptStatus)
		detail.Attempts = append(detail.Attempts, attempt)
	}
	if err := attemptRows.Err(); err != nil {
		attemptRows.Close()
		return nil, fmt.Errorf("failed to iterate execution attempts: %w", err)
	}
	attemptRows.Close()

	eventRows, err := tx.Query(ctx, `
SELECT
	id, execution_id, attempt_id, entity_type, event_type,
	from_status, to_status, actor_type, actor_id, message,
	metadata, created_at
FROM execution_events
WHERE execution_id = $1
ORDER BY created_at, id
	`, executionID)
	if err != nil {
		return nil, fmt.Errorf("failed to query execution events: %w", err)
	}

	for eventRows.Next() {
		var event ExecutionEventRecord

		if err := eventRows.Scan(
			&event.ID,
			&event.ExecutionID,
			&event.AttemptID,
			&event.EntityType,
			&event.EventType,
			&event.FromStatus,
			&event.ToStatus,
			&event.ActorType,
			&event.ActorID,
			&event.Message,
			&event.Metadata,
			&event.CreatedAt,
		); err != nil {
			eventRows.Close()
			return nil, fmt.Errorf("failed to scan execution event: %w", err)
		}

		detail.Events = append(detail.Events, event)
	}
	if err := eventRows.Err(); err != nil {
		eventRows.Close()
		return nil, fmt.Errorf("failed to iterate execution events: %w", err)
	}
	eventRows.Close()

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit execution detail transaction: %w", err)
	}

	return detail, nil
}

func (r *TaskRepository) MaterializeNextDueSchedule(
	ctx context.Context,
	input MaterializeNextDueScheduleInput,
) (*MaterializedExecution, error) {
	if input.Now.IsZero() {
		return nil, ErrInvalidTransitionInput
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to begin schedule materialization transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var scheduleID string
	var taskID string
	var scheduleType string
	var cronExpression *string
	var timezone string
	var scheduledAt time.Time
	err = tx.QueryRow(ctx, `
SELECT
	id, task_id, schedule_type, cron_expression,
	timezone, next_run_at
FROM task_schedules
WHERE enabled = TRUE
	AND next_run_at <= $1
ORDER BY next_run_at, id
FOR UPDATE SKIP LOCKED
LIMIT 1
	`, input.Now).Scan(
		&scheduleID,
		&taskID,
		&scheduleType,
		&cronExpression,
		&timezone,
		&scheduledAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoDueSchedule
	}
	if err != nil {
		return nil, fmt.Errorf("failed to claim due schedule: %w", err)
	}

	var nextRunAt *time.Time
	switch scheduleType {
	case ScheduleTypeOnce:
		// Once 没有下一次触发时间，物化成功后会被关闭。
	case ScheduleTypeCron:
		if cronExpression == nil {
			return nil, commitInvalidScheduleClosure(
				ctx,
				tx,
				scheduleID,
				input.Now,
				invalidScheduleConfiguration("cron schedule has NULL cron_expression"),
			)
		}

		next, scheduleErr := nextCronRun(*cronExpression, timezone, input.Now)
		if scheduleErr != nil {
			return nil, commitInvalidScheduleClosure(
				ctx,
				tx,
				scheduleID,
				input.Now,
				scheduleErr,
			)
		}
		nextRunAt = &next

	default:
		return nil, commitInvalidScheduleClosure(
			ctx,
			tx,
			scheduleID,
			input.Now,
			invalidScheduleConfiguration(
				fmt.Sprintf("unsupported schedule_type %q", scheduleType),
			),
		)
	}

	var taskType string
	var taskPayload []byte
	var timeoutSeconds int
	var maxAttempts int
	var retryBackoffSeconds int
	var taskEnabled bool
	var archivedAt *time.Time
	err = tx.QueryRow(ctx, `
SELECT
	task_type, payload, timeout_seconds, max_attempts,
	retry_backoff_seconds, enabled, archived_at
FROM tasks
WHERE id = $1
FOR SHARE
	`, taskID).Scan(
		&taskType,
		&taskPayload,
		&timeoutSeconds,
		&maxAttempts,
		&retryBackoffSeconds,
		&taskEnabled,
		&archivedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		if disableErr := closeClaimedSchedule(ctx, tx, scheduleID, input.Now); disableErr != nil {
			return nil, disableErr
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			return nil, fmt.Errorf("failed to commit orphan schedule closure: %w", commitErr)
		}
		return nil, fmt.Errorf("schedule %s: %w", scheduleID, ErrTaskNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query scheduled task: %w", err)
	}
	if !taskEnabled || archivedAt != nil {
		if err := closeClaimedSchedule(ctx, tx, scheduleID, input.Now); err != nil {
			return nil, err
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("failed to commit unavailable schedule closure: %w", err)
		}
		return nil, fmt.Errorf("schedule %s: %w", scheduleID, ErrTaskUnavailable)
	}

	result := &MaterializedExecution{
		ScheduleID:   scheduleID,
		ScheduleType: scheduleType,
		TaskID:       taskID,
		ScheduledAt:  scheduledAt,
		Created:      true,
	}
	idempotencyKey := fmt.Sprintf(
		"schedule:%s:%s",
		scheduleID,
		scheduledAt.UTC().Format(time.RFC3339Nano),
	)

	err = tx.QueryRow(ctx, `
INSERT INTO executions (
	id, task_id, schedule_id, idempotency_key,
	trigger_type, status, scheduled_at, next_dispatch_at,
	task_type, task_payload, timeout_seconds,
	max_attempts, retry_backoff_seconds
) VALUES (
	$1, $2, $3, $4,
	'scheduled', 'pending', $5, $5,
	$6, $7, $8,
	$9, $10
)
ON CONFLICT (schedule_id, scheduled_at)
	WHERE schedule_id IS NOT NULL
DO NOTHING
RETURNING id, task_id, created_at
	`,
		uuid.NewString(), taskID, scheduleID, idempotencyKey,
		scheduledAt, taskType, taskPayload, timeoutSeconds,
		maxAttempts, retryBackoffSeconds,
	).Scan(&result.ExecutionID, &result.TaskID, &result.CreatedAt)

	if errors.Is(err, pgx.ErrNoRows) {
		result.Created = false
		err = tx.QueryRow(ctx, `
SELECT id, task_id, created_at
FROM executions
WHERE schedule_id = $1
	AND scheduled_at = $2
		`, scheduleID, scheduledAt).Scan(
			&result.ExecutionID,
			&result.TaskID,
			&result.CreatedAt,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to materialize scheduled execution: %w", err)
	}
	if result.TaskID != taskID {
		return nil, ErrExecutionStateConflict
	}

	if result.Created {
		_, err = tx.Exec(ctx, `
INSERT INTO execution_events (
	execution_id, entity_type, event_type, from_status, to_status,
	actor_type, actor_id, message,
	metadata
) VALUES (
	$1, 'execution', 'execution_created', NULL, 'pending',
	'scheduler', NULLIF($2, ''), 'scheduled execution materialized',
	jsonb_build_object('schedule_id', $3::text)
)
		`, result.ExecutionID, input.ActorID, scheduleID)
		if err != nil {
			return nil, fmt.Errorf("failed to insert scheduled execution event: %w", err)
		}
	}

	switch scheduleType {
	case ScheduleTypeOnce:
		if err := closeTriggeredOnceSchedule(ctx, tx, scheduleID, input.Now); err != nil {
			return nil, err
		}

	case ScheduleTypeCron:
		if nextRunAt == nil {
			return nil, ErrExecutionStateConflict
		}
		if err := advanceClaimedCronSchedule(
			ctx,
			tx,
			scheduleID,
			input.Now,
			scheduledAt,
			*nextRunAt,
		); err != nil {
			return nil, err
		}
		result.NextRunAt = nextRunAt

	default:
		return nil, invalidScheduleConfiguration(
			fmt.Sprintf("unsupported schedule_type %q", scheduleType),
		)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit schedule materialization: %w", err)
	}

	return result, nil
}

func commitInvalidScheduleClosure(
	ctx context.Context,
	tx pgx.Tx,
	scheduleID string,
	closedAt time.Time,
	cause error,
) error {
	if err := closeClaimedSchedule(ctx, tx, scheduleID, closedAt); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit invalid schedule closure: %w", err)
	}
	return fmt.Errorf("schedule %s: %w", scheduleID, cause)
}

func closeClaimedSchedule(
	ctx context.Context,
	tx pgx.Tx,
	scheduleID string,
	closedAt time.Time,
) error {
	tag, err := tx.Exec(ctx, `
UPDATE task_schedules
SET
	enabled = FALSE,
	next_run_at = NULL,
	updated_at = $2
WHERE id = $1
	AND enabled = TRUE
	`, scheduleID, closedAt)
	if err != nil {
		return fmt.Errorf("failed to close schedule: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrExecutionStateConflict
	}
	return nil
}

func closeTriggeredOnceSchedule(
	ctx context.Context,
	tx pgx.Tx,
	scheduleID string,
	triggeredAt time.Time,
) error {
	tag, err := tx.Exec(ctx, `
UPDATE task_schedules
SET
	enabled = FALSE,
	next_run_at = NULL,
	last_triggered_at = $2,
	updated_at = $2
WHERE id = $1
	AND schedule_type = 'once'
	AND enabled = TRUE
	`, scheduleID, triggeredAt)
	if err != nil {
		return fmt.Errorf("failed to close triggered once schedule: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrExecutionStateConflict
	}
	return nil
}

func advanceClaimedCronSchedule(
	ctx context.Context,
	tx pgx.Tx,
	scheduleID string,
	triggeredAt time.Time,
	claimedRunAt time.Time,
	nextRunAt time.Time,
) error {
	tag, err := tx.Exec(ctx, `
UPDATE task_schedules
SET
	next_run_at = $3,
	last_triggered_at = $2,
	updated_at = $2
WHERE id = $1
	AND schedule_type = 'cron'
	AND enabled = TRUE
	AND next_run_at = $4
	`, scheduleID, triggeredAt, nextRunAt, claimedRunAt)
	if err != nil {
		return fmt.Errorf("failed to advance cron schedule: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrExecutionStateConflict
	}
	return nil
}

func (r *TaskRepository) ScheduleNextExecution(
	ctx context.Context,
	input ScheduleNextExecutionInput,
) (*ScheduledExecution, error) {
	if input.Now.IsZero() ||
		!input.AckDeadlineAt.After(input.Now) {
		return nil, ErrInvalidTransitionInput
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	execution := &ScheduledExecution{}
	var status string

	// 查询现有的已到达 scheduled_at 但还未 scheduled 的任务
	err = tx.QueryRow(ctx, `
WITH candidate AS (
	SELECT id
	FROM executions
    WHERE status = 'pending'
      AND next_dispatch_at <= $1
	ORDER BY next_dispatch_at, id
	FOR UPDATE SKIP LOCKED
	LIMIT 1
)
UPDATE executions AS e
SET
	status = 'scheduled',
	updated_at = $1
FROM candidate
WHERE e.id = candidate.id
RETURNING
	e.id, e.task_id, e.status, e.scheduled_at,
	e.task_type, e.task_payload, e.timeout_seconds,
	e.max_attempts, e.retry_backoff_seconds
	`, input.Now).Scan(
		&execution.ID, &execution.TaskID, &status, &execution.ScheduledAt,
		&execution.TaskType, &execution.TaskPayload, &execution.TimeoutSeconds,
		&execution.MaxAttempts, &execution.RetryBackoffSeconds,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoPendingExecution
	}
	if err != nil {
		return nil, fmt.Errorf("failed to schedule execution: %w", err)
	}

	execution.Status = Status(status)
	attemptID := uuid.NewString()
	var attemptStatus string

	err = tx.QueryRow(ctx, `
INSERT INTO execution_attempts (
	id, execution_id, attempt_no, status, ack_deadline_at
)
SELECT $1, $2, (COALESCE(MAX(attempt_no), 0) + 1)::smallint, 'scheduled', $3
FROM execution_attempts
WHERE execution_id = $2
RETURNING id, attempt_no, status, fencing_token, ack_deadline_at, created_at
	`, attemptID, execution.ID, input.AckDeadlineAt).Scan(
		&execution.Attempt.ID,
		&execution.Attempt.Number,
		&attemptStatus,
		&execution.Attempt.FencingToken,
		&execution.Attempt.AckDeadlineAt,
		&execution.Attempt.CreatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to schedule execution attempt: %w", err)
	}
	execution.Attempt.Status = AttemptStatus(attemptStatus)

	// 加入审计日志中
	_, err = tx.Exec(ctx, `
INSERT INTO execution_events(
	execution_id, attempt_id, entity_type, event_type, from_status, to_status,
	actor_type, actor_id, message
) VALUES
(
	$1, NULL, 'execution', 'execution_scheduled', 'pending', 'scheduled',
	'scheduler', NULLIF($3, ''), 'execution scheduled for dispatch'
),
(
	$1, $2, 'attempt', 'attempt_created', NULL, 'scheduled',
	'scheduler', NULLIF($3, ''), 'execution attempt created'
)
	`, execution.ID, execution.Attempt.ID, input.ActorID)
	if err != nil {
		return nil, fmt.Errorf("failed to insert execution event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return execution, nil
}

func (r *TaskRepository) MarkExecutionRunning(
	ctx context.Context,
	input MarkExecutionRunningInput,
) error {
	if input.ExecutionID == "" ||
		input.AttemptID == "" ||
		input.FencingToken <= 0 ||
		input.WorkerID == "" ||
		input.StartedAt.IsZero() ||
		!input.DeadlineAt.After(input.StartedAt) {
		return ErrInvalidTransitionInput
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
UPDATE execution_attempts
SET
    status = 'running',
    worker_id = $4,
    started_at = $5,
	deadline_at = $6,
	updated_at = $5
WHERE id = $2
	AND execution_id = $1
	AND fencing_token = $3
	AND status = 'scheduled'
	AND ack_deadline_at > $5
	`, input.ExecutionID, input.AttemptID, input.FencingToken,
		input.WorkerID, input.StartedAt, input.DeadlineAt)
	if err != nil {
		return fmt.Errorf("failed to mark attempt running: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrAttemptStateConflict
	}

	tag, err = tx.Exec(ctx, `
UPDATE executions
SET
    status = 'running',
    started_at = COALESCE(started_at, $2),
    updated_at = $2
WHERE id = $1
	AND status = 'scheduled'
	`, input.ExecutionID, input.StartedAt)
	if err != nil {
		return fmt.Errorf("failed to mark execution running: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrExecutionStateConflict
	}

	_, err = tx.Exec(ctx, `
INSERT INTO execution_events (
	execution_id, attempt_id, entity_type, event_type,
    from_status, to_status, actor_type, actor_id, message
) VALUES
(
	$1, NULL, 'execution', 'execution_started',
	'scheduled', 'running', 'scheduler', NULLIF($3, ''), 'execution accepted by worker'
),
(
	$1, $2, 'attempt', 'attempt_started',
	'scheduled', 'running', 'scheduler', NULLIF($3, ''), 'execution attempt accepted by worker'
)
	`, input.ExecutionID, input.AttemptID, input.ActorID)
	if err != nil {
		return fmt.Errorf("failed to insert running events: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}
	return nil
}

func (r *TaskRepository) FinalizeExecutionAttempt(
	ctx context.Context,
	input FinalizeExecutionAttemptInput,
) (*FinalizeExecutionAttemptResult, error) {
	if input.ExecutionID == "" ||
		input.AttemptID == "" ||
		input.FencingToken <= 0 ||
		input.WorkerID == "" ||
		input.FinishedAt.IsZero() {
		return nil, ErrInvalidTransitionInput
	}
	if input.Retryable &&
		input.Status != StatusFailed &&
		input.Status != StatusTimeout {
		return nil, ErrInvalidTransitionInput
	}

	attemptTo, err := terminalAttemptStatus(input.Status)
	if err != nil {
		return nil, err
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var (
		attemptNo          int
		attemptFrom        string
		executionFrom      string
		maxAttempts        int
		retryBackoffSecond int
	)

	err = tx.QueryRow(ctx, `
SELECT
	a.attempt_no,
	a.status,
	e.status,
	e.max_attempts,
	e.retry_backoff_seconds
FROM execution_attempts AS a
JOIN executions AS e
	ON e.id = a.execution_id
WHERE a.id = $2
  AND a.execution_id = $1
  AND a.fencing_token = $3
  AND a.worker_id = $4
FOR UPDATE OF a, e
	`,
		input.ExecutionID,
		input.AttemptID,
		input.FencingToken,
		input.WorkerID,
	).Scan(
		&attemptNo,
		&attemptFrom,
		&executionFrom,
		&maxAttempts,
		&retryBackoffSecond,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrAttemptStateConflict
	}
	if err != nil {
		return nil, fmt.Errorf("failed to lock execution completion state: %w", err)
	}

	if AttemptStatus(attemptFrom) != AttemptStatusRunning {
		return nil, ErrAttemptStateConflict
	}
	if Status(executionFrom) != StatusRunning {
		return nil, ErrExecutionStateConflict
	}

	willRetry := shouldRetryWorkerResult(
		input.Status,
		input.Retryable,
		attemptNo,
		maxAttempts,
	)

	executionTo := input.Status

	var nextDispatchAt *time.Time

	executionEventType := "execution_finished"
	executionEventMessage := "worker reported a terminal execution result"

	if willRetry {
		executionTo = StatusPending

		next := input.FinishedAt.Add(
			time.Duration(retryBackoffSecond) * time.Second,
		)
		nextDispatchAt = &next

		executionEventType = "execution_retry_scheduled"
		executionEventMessage =
			"worker reported retryable result; retry scheduled"
	} else if input.Retryable &&
		(input.Status == StatusFailed ||
			input.Status == StatusTimeout) {
		executionEventMessage =
			"worker reported retryable result; retry budget exhausted"
	} else if input.Status == StatusFailed ||
		input.Status == StatusTimeout {
		executionEventMessage =
			"worker reported permanent execution failure"
	}

	tag, err := tx.Exec(ctx, `
UPDATE execution_attempts
SET
	status = $5,
	output = $6,
	error_message = NULLIF($7, ''),
	finished_at = $8,
	updated_at = $8
WHERE id = $2
  AND execution_id = $1
  AND fencing_token = $3
  AND worker_id = $4
  AND status = 'running'
	`,
		input.ExecutionID,
		input.AttemptID,
		input.FencingToken,
		input.WorkerID,
		string(attemptTo),
		input.Output,
		input.ErrorMessage,
		input.FinishedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to complete execution attempt: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return nil, ErrAttemptStateConflict
	}

	tag, err = tx.Exec(ctx, `
UPDATE executions
SET
	status = $2,
	next_dispatch_at = COALESCE($3::timestamptz, next_dispatch_at),
	finished_at = CASE
		WHEN $4::boolean THEN NULL::timestamptz
		ELSE $5::timestamptz
	END,
	updated_at = $5::timestamptz
WHERE id = $1
  AND status = 'running'
	`,
		input.ExecutionID,
		string(executionTo),
		nextDispatchAt,
		willRetry,
		input.FinishedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to advance execution after result: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return nil, ErrExecutionStateConflict
	}

	tag, err = tx.Exec(ctx, `
INSERT INTO execution_events (
	execution_id,
	attempt_id,
	entity_type,
	event_type,
	from_status,
	to_status,
	actor_type,
	actor_id,
	message
) VALUES
(
	$1,
	NULL,
	'execution',
	$3,
	$4,
	$5,
	'worker',
	NULLIF($6, ''),
	$7
),
(
	$1,
	$2,
	'attempt',
	'attempt_finished',
	$8,
	$9,
	'worker',
	NULLIF($6, ''),
	'worker reported a terminal attempt result'
)
	`,
		input.ExecutionID,
		input.AttemptID,
		executionEventType,
		executionFrom,
		string(executionTo),
		input.WorkerID,
		executionEventMessage,
		attemptFrom,
		string(attemptTo),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to insert completion events: %w", err)
	}
	if tag.RowsAffected() != 2 {
		return nil, fmt.Errorf(
			"unexpected completion event count: got %d, want 2",
			tag.RowsAffected(),
		)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit completion transaction: %w", err)
	}

	return &FinalizeExecutionAttemptResult{
		ExecutionID:     input.ExecutionID,
		AttemptID:       input.AttemptID,
		AttemptNo:       attemptNo,
		AttemptStatus:   attemptTo,
		ExecutionStatus: executionTo,
		WillRetry:       willRetry,
		NextDispatchAt:  nextDispatchAt,
	}, nil
}

func (r *TaskRepository) RecoverExpiredAttempt(
	ctx context.Context,
	input RecoverExpiredAttemptInput,
) (*RecoveryResult, error) {
	if input.Now.IsZero() {
		return nil, ErrInvalidTransitionInput
	}

	result := &RecoveryResult{}

	var executionFrom string
	var executionTo string
	var attemptFrom string
	var attemptTo string
	var eventCount int

	err := r.pool.QueryRow(ctx, `
WITH candidate AS (
	SELECT
		a.id AS attempt_id,
		a.execution_id,
		a.attempt_no,
		COALESCE(a.worker_id, '') AS worker_id,
		a.status AS attempt_from_status,
		e.status AS execution_from_status,
		e.max_attempts,
		e.retry_backoff_seconds
	FROM execution_attempts AS a
	JOIN executions AS e
		ON e.id = a.execution_id
	WHERE (
		(a.status = 'scheduled' AND a.ack_deadline_at <= $1)
		OR
		(a.status = 'running' AND a.deadline_at <= $1)
	)
		AND e.status = a.status
	ORDER BY
		CASE
			WHEN a.status = 'scheduled' THEN a.ack_deadline_at
			ELSE a.deadline_at
		END,
		a.id
	FOR UPDATE OF a, e SKIP LOCKED
	LIMIT 1
),
decision AS (
	SELECT
		c.*,

		CASE
			WHEN c.attempt_from_status = 'scheduled' THEN 'rejected'
			ELSE 'timeout'
		END AS attempt_to_status,

		c.attempt_no < c.max_attempts AS will_retry,

		CASE
			WHEN c.attempt_no < c.max_attempts THEN 'pending'
			WHEN c.attempt_from_status = 'scheduled' THEN 'failed'
			ELSE 'timeout'
		END AS execution_to_status,

		CASE
			WHEN c.attempt_no < c.max_attempts
			THEN $1 + c.retry_backoff_seconds * interval '1 second'
			ELSE NULL
		END AS next_dispatch_at,

		CASE
			WHEN c.attempt_from_status = 'scheduled'
			THEN 'assignment acknowledgement deadline exceeded'
			ELSE 'execution deadline exceeded'
		END AS error_message
	FROM candidate AS c
),
updated_attempt AS (
	UPDATE execution_attempts AS a
	SET
		status = d.attempt_to_status,
		error_message = d.error_message,
		finished_at = $1,
		updated_at = $1
	FROM decision AS d
	WHERE a.id = d.attempt_id
	RETURNING a.id
),
updated_execution AS (
	UPDATE executions AS e
	SET
		status = d.execution_to_status,
		next_dispatch_at = COALESCE(
			d.next_dispatch_at,
			e.next_dispatch_at
		),
		finished_at = CASE
			WHEN d.will_retry THEN NULL
			ELSE $1
		END,
		updated_at = $1
	FROM decision AS d
	WHERE e.id = d.execution_id
	RETURNING e.id
),
inserted_events AS (
	INSERT INTO execution_events (
		execution_id,
		attempt_id,
		entity_type,
		event_type,
		from_status,
		to_status,
		actor_type,
		actor_id,
		message
	)
	SELECT
		d.execution_id,
		event.attempt_id,
		event.entity_type,
		event.event_type,
		event.from_status,
		event.to_status,
		'scheduler',
		NULLIF($2, ''),
		event.message
	FROM decision AS d
	CROSS JOIN LATERAL (
		VALUES
		(
			NULL::uuid,
			'execution'::text,
			CASE
				WHEN d.will_retry THEN 'execution_retry_scheduled'
				ELSE 'execution_recovery_finished'
			END,
			d.execution_from_status,
			d.execution_to_status,
			CASE
				WHEN d.will_retry
				THEN 'expired attempt recovered; retry scheduled'
				ELSE 'expired attempt recovered; retry budget exhausted'
			END
		),
		(
			d.attempt_id,
			'attempt'::text,
			CASE
				WHEN d.attempt_from_status = 'scheduled'
				THEN 'attempt_ack_timeout'
				ELSE 'attempt_execution_timeout'
			END,
			d.attempt_from_status,
			d.attempt_to_status,
			d.error_message
		)
	) AS event(
		attempt_id,
		entity_type,
		event_type,
		from_status,
		to_status,
		message
	)
	RETURNING id
)
SELECT
	d.execution_id,
	d.attempt_id,
	d.attempt_no,
	d.worker_id,
	d.execution_from_status,
	d.execution_to_status,
	d.attempt_from_status,
	d.attempt_to_status,
	d.next_dispatch_at,
	(SELECT count(*)::int FROM inserted_events)
FROM decision AS d
JOIN updated_attempt AS ua
  ON ua.id = d.attempt_id
JOIN updated_execution AS ue
  ON ue.id = d.execution_id
	`, input.Now, input.ActorID).Scan(
		&result.ExecutionID,
		&result.AttemptID,
		&result.AttemptNo,
		&result.WorkerID,
		&executionFrom,
		&executionTo,
		&attemptFrom,
		&attemptTo,
		&result.NextDispatchAt,
		&eventCount,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoRecoverableAttempt
	}
	if err != nil {
		return nil, fmt.Errorf("failed to recover expired attempt: %w", err)
	}
	if eventCount != 2 {
		return nil, fmt.Errorf("unexpected recovery event count: got %d, want 2", eventCount)
	}

	result.PreviousExecutionStatus = Status(executionFrom)
	result.PreviousAttemptStatus = AttemptStatus(attemptFrom)
	result.ExecutionStatus = Status(executionTo)
	result.AttemptStatus = AttemptStatus(attemptTo)

	return result, nil
}
