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

func (r *TaskRepository) CreateManualExecution(
	ctx context.Context,
	input CreateManualExecutionInput,
) (*ExecutionRecord, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 通过 Input 的 taskID 查询任务是否存在/是否已经 Archived/是否 disabled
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

	// 写入 execution 表
	execution := &ExecutionRecord{}
	var status string
	created := true

	err = tx.QueryRow(ctx, `
INSERT INTO executions (
    id, task_id, idempotency_key, 
    trigger_type, status, scheduled_at,
    task_type, task_payload, timeout_seconds, max_attempts, retry_backoff_seconds
) VALUES (
    $1, $2, $3,
    'manual', 'pending', $4,
    $5, $6, $7, $8, $9
) ON CONFLICT (idempotency_key) DO NOTHING
RETURNING
	id, task_id, idempotency_key,
	status, scheduled_at, created_at
	`,
		uuid.NewString(), input.TaskID, input.IdempotencyKey, input.ScheduledAt,
		taskType, payload, timeoutSeconds, maxAttempts, retryBackoffSeconds).Scan(
		&execution.ID, &execution.TaskID, &execution.IdempotencyKey,
		&status, &execution.ScheduledAt, &execution.CreatedAt,
	)

	// 相同幂等键的 execution 已经成功创建过，则读取数据库中已有的结果
	if errors.Is(err, pgx.ErrNoRows) {
		created = false

		err = tx.QueryRow(ctx, `
SELECT
	id, task_id, idempotency_key,
	status, scheduled_at, created_at
FROM executions
WHERE idempotency_key = $1
		`, input.IdempotencyKey).Scan(
			&execution.ID, &execution.TaskID, &execution.IdempotencyKey,
			&status, &execution.ScheduledAt, &execution.CreatedAt,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query: %w", err)
	}

	execution.Status = Status(status)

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

func (r *TaskRepository) ScheduleNextExecution(
	ctx context.Context,
	input ScheduleNextExecutionInput,
) (*ScheduledExecution, error) {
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
      AND scheduled_at <= $1
	ORDER BY scheduled_at, id
	FOR UPDATE SKIP LOCKED
	LIMIT 1
)
UPDATE executions AS e
SET
	status = 'scheduled',
	updated_at = now()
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
	id, execution_id, attempt_no, status
)
SELECT $1, $2, (COALESCE(MAX(attempt_no), 0) + 1)::smallint, 'scheduled'
FROM execution_attempts
WHERE execution_id = $2
RETURNING id, attempt_no, status, fencing_token, created_at
	`, attemptID, execution.ID).Scan(
		&execution.Attempt.ID,
		&execution.Attempt.Number,
		&attemptStatus,
		&execution.Attempt.FencingToken,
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
