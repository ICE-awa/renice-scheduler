package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/ICE-awa/renice-scheduler/internal/httptask"
	"github.com/ICE-awa/renice-scheduler/internal/task"
)

const (
	maxControlRequestBodyBytes = httptask.MaxPayloadBytes + 64<<10
	defaultShutdownTimeout     = 10 * time.Second
	readinessCheckTimeout      = 1500 * time.Millisecond
)

var (
	ErrHTTPAddressRequired = errors.New("HTTP address is required")
	ErrAdminAPIKeyRequired = errors.New("admin API key is required")
	ErrControlServiceNil   = errors.New("control service is required")
	ErrReadinessCheckerNil = errors.New("readiness checker is required")
)

type ControlService interface {
	CreateTask(context.Context, task.CreateTaskCommand) (*task.TaskRecord, error)
	CreateSchedule(context.Context, task.CreateScheduleCommand) (*task.ScheduleRecord, error)
	TriggerManualExecution(context.Context, task.TriggerManualExecutionCommand) (*task.ExecutionRecord, error)
	GetExecutionDetail(context.Context, string) (*task.ExecutionDetail, error)
}

type ReadinessChecker interface {
	Ping(context.Context) error
}

type Server struct {
	server          *http.Server
	service         ControlService
	readiness       ReadinessChecker
	adminAPIKeyHash [sha256.Size]byte
	shutdownTimeout time.Duration
}

func NewServer(
	address string,
	adminAPIKey string,
	service ControlService,
	readiness ReadinessChecker,
) (*Server, error) {
	if strings.TrimSpace(address) == "" {
		return nil, ErrHTTPAddressRequired
	}
	if strings.TrimSpace(adminAPIKey) == "" {
		return nil, ErrAdminAPIKeyRequired
	}
	if service == nil {
		return nil, ErrControlServiceNil
	}
	if readiness == nil {
		return nil, ErrReadinessCheckerNil
	}

	server := &Server{
		service:         service,
		readiness:       readiness,
		adminAPIKeyHash: sha256.Sum256([]byte(adminAPIKey)),
		shutdownTimeout: defaultShutdownTimeout,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", server.handleLive)
	mux.HandleFunc("GET /readyz", server.handleReady)
	mux.Handle("POST /api/v1/tasks", server.authenticate(http.HandlerFunc(server.handleCreateTask)))
	mux.Handle("POST /api/v1/tasks/{task_id}/schedules", server.authenticate(http.HandlerFunc(server.handleCreateSchedule)))
	mux.Handle("POST /api/v1/tasks/{task_id}/executions", server.authenticate(http.HandlerFunc(server.handleTriggerExecution)))
	mux.Handle("GET /api/v1/executions/{execution_id}", server.authenticate(http.HandlerFunc(server.handleGetExecution)))

	server.server = &http.Server{
		Addr:              address,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}
	return server, nil
}

// Handler 让单元测试直接通过 httptest 验证 HTTP 契约，不占用本机端口。
func (s *Server) Handler() http.Handler {
	return s.server.Handler
}

func (s *Server) Run(ctx context.Context) error {
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- s.server.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("control API stopped: %w", err)

	case <-ctx.Done():
		shutdownTimeout := s.shutdownTimeout
		if shutdownTimeout <= 0 {
			shutdownTimeout = defaultShutdownTimeout
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		if err := s.server.Shutdown(shutdownCtx); err != nil {
			_ = s.server.Close()
			<-serveErr
			return fmt.Errorf("failed to shut down control API: %w", err)
		}
		err := <-serveErr
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("control API stopped during shutdown: %w", err)
		}
		return nil
	}
}

func (s *Server) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		scheme, token, found := strings.Cut(request.Header.Get("Authorization"), " ")
		providedHash := sha256.Sum256([]byte(token))
		authorized := found &&
			strings.EqualFold(scheme, "Bearer") &&
			token != "" &&
			subtle.ConstantTimeCompare(providedHash[:], s.adminAPIKeyHash[:]) == 1

		if !authorized {
			response.Header().Set("WWW-Authenticate", "Bearer")
			writeAPIError(response, http.StatusUnauthorized, "unauthorized", "a valid admin API key is required")
			return
		}
		next.ServeHTTP(response, request)
	})
}

func (s *Server) handleLive(response http.ResponseWriter, _ *http.Request) {
	writeJSON(response, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReady(response http.ResponseWriter, request *http.Request) {
	ctx, cancel := context.WithTimeout(request.Context(), readinessCheckTimeout)
	defer cancel()

	if err := s.readiness.Ping(ctx); err != nil {
		writeJSON(response, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
		return
	}
	writeJSON(response, http.StatusOK, map[string]string{"status": "ok"})
}

type createTaskRequest struct {
	Name                string          `json:"name"`
	Description         string          `json:"description,omitempty"`
	TaskType            string          `json:"task_type"`
	Payload             json.RawMessage `json:"payload"`
	TimeoutSeconds      *int            `json:"timeout_seconds,omitempty"`
	MaxAttempts         *int            `json:"max_attempts,omitempty"`
	RetryBackoffSeconds *int            `json:"retry_backoff_seconds,omitempty"`
	Enabled             *bool           `json:"enabled,omitempty"`
}

type taskResponse struct {
	ID                  string          `json:"id"`
	Name                string          `json:"name"`
	Description         string          `json:"description"`
	TaskType            string          `json:"task_type"`
	Payload             json.RawMessage `json:"payload"`
	TimeoutSeconds      int             `json:"timeout_seconds"`
	MaxAttempts         int             `json:"max_attempts"`
	RetryBackoffSeconds int             `json:"retry_backoff_seconds"`
	Enabled             bool            `json:"enabled"`
	ArchivedAt          *time.Time      `json:"archived_at,omitempty"`
	CreatedAt           time.Time       `json:"created_at"`
	UpdatedAt           time.Time       `json:"updated_at"`
}

func (s *Server) handleCreateTask(response http.ResponseWriter, request *http.Request) {
	var body createTaskRequest
	if err := decodeJSONBody(response, request, &body); err != nil {
		writeAPIError(response, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	record, err := s.service.CreateTask(request.Context(), task.CreateTaskCommand{
		Name:                body.Name,
		Description:         body.Description,
		TaskType:            body.TaskType,
		Payload:             body.Payload,
		TimeoutSeconds:      body.TimeoutSeconds,
		MaxAttempts:         body.MaxAttempts,
		RetryBackoffSeconds: body.RetryBackoffSeconds,
		Enabled:             body.Enabled,
	})
	if err != nil {
		s.handleServiceError(response, request, err)
		return
	}
	if !json.Valid(record.Payload) {
		s.handleServiceError(response, request, errors.New("repository returned invalid task payload JSON"))
		return
	}

	writeJSON(response, http.StatusCreated, taskResponse{
		ID: record.ID, Name: record.Name, Description: record.Description,
		TaskType: record.TaskType, Payload: json.RawMessage(record.Payload),
		TimeoutSeconds: record.TimeoutSeconds, MaxAttempts: record.MaxAttempts,
		RetryBackoffSeconds: record.RetryBackoffSeconds, Enabled: record.Enabled,
		ArchivedAt: record.ArchivedAt, CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt,
	})
}

type createScheduleRequest struct {
	ScheduleType   string     `json:"schedule_type"`
	CronExpression string     `json:"cron_expression,omitempty"`
	RunAt          *time.Time `json:"run_at,omitempty"`
	Timezone       string     `json:"timezone,omitempty"`
}

type scheduleResponse struct {
	ID              string     `json:"id"`
	TaskID          string     `json:"task_id"`
	ScheduleType    string     `json:"schedule_type"`
	CronExpression  *string    `json:"cron_expression,omitempty"`
	RunAt           *time.Time `json:"run_at,omitempty"`
	Timezone        string     `json:"timezone"`
	NextRunAt       *time.Time `json:"next_run_at,omitempty"`
	LastTriggeredAt *time.Time `json:"last_triggered_at,omitempty"`
	Enabled         bool       `json:"enabled"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

func (s *Server) handleCreateSchedule(response http.ResponseWriter, request *http.Request) {
	var body createScheduleRequest
	if err := decodeJSONBody(response, request, &body); err != nil {
		writeAPIError(response, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	record, err := s.service.CreateSchedule(request.Context(), task.CreateScheduleCommand{
		TaskID:         request.PathValue("task_id"),
		ScheduleType:   body.ScheduleType,
		CronExpression: body.CronExpression,
		RunAt:          body.RunAt,
		Timezone:       body.Timezone,
	})
	if err != nil {
		s.handleServiceError(response, request, err)
		return
	}

	writeJSON(response, http.StatusCreated, scheduleResponse{
		ID: record.ID, TaskID: record.TaskID, ScheduleType: record.ScheduleType,
		CronExpression: record.CronExpression, RunAt: record.RunAt,
		Timezone: record.Timezone, NextRunAt: record.NextRunAt,
		LastTriggeredAt: record.LastTriggeredAt, Enabled: record.Enabled,
		CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt,
	})
}

type executionResponse struct {
	ID             string      `json:"id"`
	TaskID         string      `json:"task_id"`
	IdempotencyKey string      `json:"idempotency_key"`
	Status         task.Status `json:"status"`
	ScheduledAt    time.Time   `json:"scheduled_at"`
	CreatedAt      time.Time   `json:"created_at"`
	Created        bool        `json:"created"`
}

func (s *Server) handleTriggerExecution(response http.ResponseWriter, request *http.Request) {
	record, err := s.service.TriggerManualExecution(request.Context(), task.TriggerManualExecutionCommand{
		TaskID:         request.PathValue("task_id"),
		IdempotencyKey: request.Header.Get("Idempotency-Key"),
	})
	if err != nil {
		s.handleServiceError(response, request, err)
		return
	}

	statusCode := http.StatusOK
	if record.Created {
		statusCode = http.StatusCreated
	}
	writeJSON(response, statusCode, executionResponse{
		ID: record.ID, TaskID: record.TaskID, IdempotencyKey: record.IdempotencyKey,
		Status: record.Status, ScheduledAt: record.ScheduledAt,
		CreatedAt: record.CreatedAt, Created: record.Created,
	})
}

type executionDetailResponse struct {
	ID                  string                     `json:"id"`
	TaskID              string                     `json:"task_id"`
	ScheduleID          *string                    `json:"schedule_id,omitempty"`
	IdempotencyKey      string                     `json:"idempotency_key"`
	TriggerType         string                     `json:"trigger_type"`
	Status              task.Status                `json:"status"`
	ScheduledAt         time.Time                  `json:"scheduled_at"`
	NextDispatchAt      time.Time                  `json:"next_dispatch_at"`
	TaskType            string                     `json:"task_type"`
	TimeoutSeconds      int                        `json:"timeout_seconds"`
	MaxAttempts         int                        `json:"max_attempts"`
	RetryBackoffSeconds int                        `json:"retry_backoff_seconds"`
	StartedAt           *time.Time                 `json:"started_at,omitempty"`
	FinishedAt          *time.Time                 `json:"finished_at,omitempty"`
	CreatedAt           time.Time                  `json:"created_at"`
	UpdatedAt           time.Time                  `json:"updated_at"`
	Attempts            []executionAttemptResponse `json:"attempts"`
	Events              []executionEventResponse   `json:"events"`
}

type executionAttemptResponse struct {
	ID            string             `json:"id"`
	AttemptNo     int                `json:"attempt_no"`
	WorkerID      *string            `json:"worker_id,omitempty"`
	Status        task.AttemptStatus `json:"status"`
	FencingToken  int64              `json:"fencing_token"`
	AckDeadlineAt *time.Time         `json:"ack_deadline_at,omitempty"`
	DeadlineAt    *time.Time         `json:"deadline_at,omitempty"`
	StartedAt     *time.Time         `json:"started_at,omitempty"`
	FinishedAt    *time.Time         `json:"finished_at,omitempty"`
	Output        json.RawMessage    `json:"output,omitempty"`
	OutputBase64  string             `json:"output_base64,omitempty"`
	ErrorMessage  *string            `json:"error_message,omitempty"`
	CreatedAt     time.Time          `json:"created_at"`
	UpdatedAt     time.Time          `json:"updated_at"`
}

type executionEventResponse struct {
	ID         int64           `json:"id"`
	AttemptID  *string         `json:"attempt_id,omitempty"`
	EntityType string          `json:"entity_type"`
	EventType  string          `json:"event_type"`
	FromStatus *string         `json:"from_status,omitempty"`
	ToStatus   *string         `json:"to_status,omitempty"`
	ActorType  string          `json:"actor_type"`
	ActorID    *string         `json:"actor_id,omitempty"`
	Message    *string         `json:"message,omitempty"`
	Metadata   json.RawMessage `json:"metadata"`
	CreatedAt  time.Time       `json:"created_at"`
}

func (s *Server) handleGetExecution(response http.ResponseWriter, request *http.Request) {
	detail, err := s.service.GetExecutionDetail(request.Context(), request.PathValue("execution_id"))
	if err != nil {
		s.handleServiceError(response, request, err)
		return
	}

	result := executionDetailResponse{
		ID: detail.ID, TaskID: detail.TaskID, ScheduleID: detail.ScheduleID,
		IdempotencyKey: detail.IdempotencyKey, TriggerType: detail.TriggerType,
		Status: detail.Status, ScheduledAt: detail.ScheduledAt, NextDispatchAt: detail.NextDispatchAt,
		TaskType: detail.TaskType, TimeoutSeconds: detail.TimeoutSeconds,
		MaxAttempts: detail.MaxAttempts, RetryBackoffSeconds: detail.RetryBackoffSeconds,
		StartedAt: detail.StartedAt, FinishedAt: detail.FinishedAt,
		CreatedAt: detail.CreatedAt, UpdatedAt: detail.UpdatedAt,
		Attempts: make([]executionAttemptResponse, 0, len(detail.Attempts)),
		Events:   make([]executionEventResponse, 0, len(detail.Events)),
	}

	for _, attempt := range detail.Attempts {
		item := executionAttemptResponse{
			ID: attempt.ID, AttemptNo: attempt.AttemptNo, WorkerID: attempt.WorkerID,
			Status: attempt.Status, FencingToken: attempt.FencingToken,
			AckDeadlineAt: attempt.AckDeadlineAt, DeadlineAt: attempt.DeadlineAt,
			StartedAt: attempt.StartedAt, FinishedAt: attempt.FinishedAt,
			ErrorMessage: attempt.ErrorMessage, CreatedAt: attempt.CreatedAt, UpdatedAt: attempt.UpdatedAt,
		}
		if len(attempt.Output) > 0 {
			if json.Valid(attempt.Output) {
				item.Output = json.RawMessage(attempt.Output)
			} else {
				item.OutputBase64 = base64.StdEncoding.EncodeToString(attempt.Output)
			}
		}
		result.Attempts = append(result.Attempts, item)
	}

	for _, event := range detail.Events {
		if !json.Valid(event.Metadata) {
			s.handleServiceError(response, request, errors.New("repository returned invalid event metadata JSON"))
			return
		}
		result.Events = append(result.Events, executionEventResponse{
			ID: event.ID, AttemptID: event.AttemptID, EntityType: event.EntityType,
			EventType: event.EventType, FromStatus: event.FromStatus, ToStatus: event.ToStatus,
			ActorType: event.ActorType, ActorID: event.ActorID, Message: event.Message,
			Metadata: json.RawMessage(event.Metadata), CreatedAt: event.CreatedAt,
		})
	}
	writeJSON(response, http.StatusOK, result)
}

func (s *Server) handleServiceError(response http.ResponseWriter, request *http.Request, err error) {
	switch {
	case errors.Is(err, task.ErrInvalidControlInput), errors.Is(err, httptask.ErrInvalidPayload):
		writeAPIError(response, http.StatusBadRequest, "invalid_request", publicValidationMessage(err))
	case errors.Is(err, task.ErrTaskNotFound):
		writeAPIError(response, http.StatusNotFound, "task_not_found", "task not found")
	case errors.Is(err, task.ErrExecutionNotFound):
		writeAPIError(response, http.StatusNotFound, "execution_not_found", "execution not found")
	case errors.Is(err, task.ErrTaskUnavailable):
		writeAPIError(response, http.StatusConflict, "task_unavailable", "task is disabled or archived")
	case errors.Is(err, task.ErrIdempotencyConflict):
		writeAPIError(response, http.StatusConflict, "idempotency_conflict", "Idempotency-Key belongs to another request")
	default:
		slog.Error("control API request failed",
			slog.String("method", request.Method),
			slog.String("path", request.URL.Path),
			slog.String("error", err.Error()),
		)
		writeAPIError(response, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

func publicValidationMessage(err error) string {
	message := err.Error()
	for _, prefix := range []string{
		task.ErrInvalidControlInput.Error() + ": ",
		httptask.ErrInvalidPayload.Error() + ": ",
	} {
		message = strings.TrimPrefix(message, prefix)
	}
	return message
}

func decodeJSONBody(response http.ResponseWriter, request *http.Request, destination any) error {
	request.Body = http.MaxBytesReader(response, request.Body, maxControlRequestBodyBytes)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("request body is required")
		}
		return fmt.Errorf("invalid JSON body: %v", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("request body must contain one JSON object")
	}
	return nil
}

type errorEnvelope struct {
	Error apiError `json:"error"`
}

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeAPIError(response http.ResponseWriter, status int, code, message string) {
	writeJSON(response, status, errorEnvelope{Error: apiError{Code: code, Message: message}})
}

func writeJSON(response http.ResponseWriter, status int, value any) {
	response.Header().Set("Content-Type", "application/json; charset=utf-8")
	response.Header().Set("Cache-Control", "no-store")
	response.WriteHeader(status)
	if err := json.NewEncoder(response).Encode(value); err != nil {
		slog.Error("failed to encode control API response", slog.String("error", err.Error()))
	}
}
