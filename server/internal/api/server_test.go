package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ICE-awa/renice-scheduler/internal/task"
	"github.com/google/uuid"
)

const testAdminAPIKey = "test-admin-api-key"

type fakeControlService struct {
	createTaskCommand     task.CreateTaskCommand
	createTaskResult      *task.TaskRecord
	createTaskErr         error
	createScheduleCommand task.CreateScheduleCommand
	createScheduleResult  *task.ScheduleRecord
	createScheduleErr     error
	triggerCommand        task.TriggerManualExecutionCommand
	triggerResult         *task.ExecutionRecord
	triggerErr            error
	executionID           string
	executionDetail       *task.ExecutionDetail
	executionDetailErr    error
}

type fakeReadinessChecker struct {
	err   error
	calls int
}

func (c *fakeReadinessChecker) Ping(_ context.Context) error {
	c.calls++
	return c.err
}

func (s *fakeControlService) CreateTask(
	_ context.Context,
	command task.CreateTaskCommand,
) (*task.TaskRecord, error) {
	s.createTaskCommand = command
	return s.createTaskResult, s.createTaskErr
}

func (s *fakeControlService) TriggerManualExecution(
	_ context.Context,
	command task.TriggerManualExecutionCommand,
) (*task.ExecutionRecord, error) {
	s.triggerCommand = command
	return s.triggerResult, s.triggerErr
}

func (s *fakeControlService) CreateSchedule(
	_ context.Context,
	command task.CreateScheduleCommand,
) (*task.ScheduleRecord, error) {
	s.createScheduleCommand = command
	return s.createScheduleResult, s.createScheduleErr
}

func (s *fakeControlService) GetExecutionDetail(
	_ context.Context,
	executionID string,
) (*task.ExecutionDetail, error) {
	s.executionID = executionID
	return s.executionDetail, s.executionDetailErr
}

func newTestServer(t *testing.T, service ControlService) *Server {
	t.Helper()
	return newTestServerWithReadiness(t, service, &fakeReadinessChecker{})
}

func newTestServerWithReadiness(
	t *testing.T,
	service ControlService,
	readiness ReadinessChecker,
) *Server {
	t.Helper()

	server, err := NewServer(":0", testAdminAPIKey, service, readiness)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}
	return server
}

func authorizedRequest(method, target string, body []byte) *http.Request {
	request := httptest.NewRequest(method, target, bytes.NewReader(body))
	request.Header.Set("Authorization", "Bearer "+testAdminAPIKey)
	return request
}

func TestServerHealthEndpoints(t *testing.T) {
	t.Run("liveness stays healthy when readiness fails", func(t *testing.T) {
		checker := &fakeReadinessChecker{err: errors.New("database unavailable")}
		server := newTestServerWithReadiness(t, &fakeControlService{}, checker)
		response := httptest.NewRecorder()

		server.Handler().ServeHTTP(
			response,
			httptest.NewRequest(http.MethodGet, "/livez", nil),
		)

		if response.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
		}
		if checker.calls != 0 {
			t.Fatalf("readiness Ping calls = %d, want 0", checker.calls)
		}
	})

	t.Run("readiness succeeds when database ping succeeds", func(t *testing.T) {
		checker := &fakeReadinessChecker{}
		server := newTestServerWithReadiness(t, &fakeControlService{}, checker)
		response := httptest.NewRecorder()

		server.Handler().ServeHTTP(
			response,
			httptest.NewRequest(http.MethodGet, "/readyz", nil),
		)

		if response.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
		}
		if checker.calls != 1 {
			t.Fatalf("readiness Ping calls = %d, want 1", checker.calls)
		}
	})

	t.Run("readiness fails without leaking database error", func(t *testing.T) {
		checker := &fakeReadinessChecker{err: errors.New("secret database address")}
		server := newTestServerWithReadiness(t, &fakeControlService{}, checker)
		response := httptest.NewRecorder()

		server.Handler().ServeHTTP(
			response,
			httptest.NewRequest(http.MethodGet, "/readyz", nil),
		)

		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
		}
		if checker.calls != 1 {
			t.Fatalf("readiness Ping calls = %d, want 1", checker.calls)
		}
		if strings.Contains(response.Body.String(), "secret database address") {
			t.Fatal("readiness response leaked database error")
		}
	})
}

func TestServerRequiresAdminAPIKey(t *testing.T) {
	service := &fakeControlService{}
	server := newTestServer(t, service)
	response := httptest.NewRecorder()

	request := httptest.NewRequest(http.MethodPost, "/api/v1/tasks", strings.NewReader(`{}`))
	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", response.Code)
	}
	if service.createTaskCommand.Name != "" {
		t.Fatal("service was called without authorization")
	}
}

func TestServerCreatesTask(t *testing.T) {
	now := time.Date(2026, time.July, 30, 2, 0, 0, 0, time.UTC)
	service := &fakeControlService{
		createTaskResult: &task.TaskRecord{
			ID: uuid.NewString(), Name: "health check", TaskType: "http",
			Payload:        []byte(`{"url":"https://example.com/health","method":"GET"}`),
			TimeoutSeconds: 30, MaxAttempts: 3, RetryBackoffSeconds: 5,
			Enabled: true, CreatedAt: now, UpdatedAt: now,
		},
	}
	server := newTestServer(t, service)
	response := httptest.NewRecorder()
	request := authorizedRequest(http.MethodPost, "/api/v1/tasks", []byte(`{
		"name":"health check",
		"task_type":"http",
		"payload":{"url":"https://example.com/health"}
	}`))

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if service.createTaskCommand.Name != "health check" {
		t.Fatalf("CreateTask command = %#v", service.createTaskCommand)
	}
}

func TestServerRejectsUnknownTaskFields(t *testing.T) {
	service := &fakeControlService{}
	server := newTestServer(t, service)
	response := httptest.NewRecorder()
	request := authorizedRequest(http.MethodPost, "/api/v1/tasks", []byte(`{
		"name":"health check",
		"task_type":"http",
		"payload":{"url":"https://example.com"},
		"unknown":true
	}`))

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
}

func TestServerCreatesOnceSchedule(t *testing.T) {
	now := time.Date(2026, time.July, 30, 2, 0, 0, 0, time.UTC)
	runAt := now.Add(time.Hour)
	taskID := uuid.NewString()
	scheduleID := uuid.NewString()
	service := &fakeControlService{
		createScheduleResult: &task.ScheduleRecord{
			ID: scheduleID, TaskID: taskID, ScheduleType: task.ScheduleTypeOnce,
			RunAt: &runAt, Timezone: "Asia/Shanghai", NextRunAt: &runAt,
			Enabled: true, CreatedAt: now, UpdatedAt: now,
		},
	}
	server := newTestServer(t, service)
	response := httptest.NewRecorder()
	request := authorizedRequest(
		http.MethodPost,
		"/api/v1/tasks/"+taskID+"/schedules",
		[]byte(`{"schedule_type":"once","run_at":"2026-07-30T03:00:00Z"}`),
	)

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if service.createScheduleCommand.TaskID != taskID ||
		service.createScheduleCommand.ScheduleType != task.ScheduleTypeOnce ||
		service.createScheduleCommand.RunAt == nil ||
		!service.createScheduleCommand.RunAt.Equal(runAt) {
		t.Fatalf("CreateSchedule command = %#v", service.createScheduleCommand)
	}

	var body scheduleResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("json.Unmarshal(response) error = %v", err)
	}
	if body.ID != scheduleID || body.NextRunAt == nil || !body.NextRunAt.Equal(runAt) {
		t.Fatalf("schedule response = %#v", body)
	}
}

func TestServerCreatesCronSchedule(t *testing.T) {
	now := time.Date(2026, time.July, 30, 2, 0, 0, 0, time.UTC)
	nextRunAt := now.Add(time.Hour)
	taskID := uuid.NewString()
	scheduleID := uuid.NewString()
	expression := "0 9 * * *"
	service := &fakeControlService{
		createScheduleResult: &task.ScheduleRecord{
			ID: scheduleID, TaskID: taskID, ScheduleType: task.ScheduleTypeCron,
			CronExpression: &expression, Timezone: "Asia/Shanghai",
			NextRunAt: &nextRunAt, Enabled: true, CreatedAt: now, UpdatedAt: now,
		},
	}
	server := newTestServer(t, service)
	response := httptest.NewRecorder()
	request := authorizedRequest(
		http.MethodPost,
		"/api/v1/tasks/"+taskID+"/schedules",
		[]byte(`{
			"schedule_type":"cron",
			"cron_expression":"0 9 * * *",
			"timezone":"Asia/Shanghai"
		}`),
	)

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	command := service.createScheduleCommand
	if command.TaskID != taskID ||
		command.ScheduleType != task.ScheduleTypeCron ||
		command.CronExpression != expression ||
		command.Timezone != "Asia/Shanghai" ||
		command.RunAt != nil {
		t.Fatalf("CreateSchedule command = %#v", command)
	}

	var body scheduleResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("json.Unmarshal(response) error = %v", err)
	}
	if body.ID != scheduleID ||
		body.CronExpression == nil || *body.CronExpression != expression ||
		body.RunAt != nil ||
		body.NextRunAt == nil || !body.NextRunAt.Equal(nextRunAt) {
		t.Fatalf("schedule response = %#v", body)
	}
}

func TestServerReturnsCreatedThenOKForIdempotentExecution(t *testing.T) {
	taskID := uuid.NewString()
	service := &fakeControlService{
		triggerResult: &task.ExecutionRecord{
			ID: uuid.NewString(), TaskID: taskID, IdempotencyKey: "manual-001",
			Status: task.StatusPending, Created: true,
		},
	}
	server := newTestServer(t, service)

	call := func() *httptest.ResponseRecorder {
		response := httptest.NewRecorder()
		request := authorizedRequest(http.MethodPost, "/api/v1/tasks/"+taskID+"/executions", nil)
		request.Header.Set("Idempotency-Key", "manual-001")
		server.Handler().ServeHTTP(response, request)
		return response
	}

	if response := call(); response.Code != http.StatusCreated {
		t.Fatalf("new execution status = %d, body = %s", response.Code, response.Body.String())
	}
	service.triggerResult.Created = false
	if response := call(); response.Code != http.StatusOK {
		t.Fatalf("existing execution status = %d, body = %s", response.Code, response.Body.String())
	}
	if service.triggerCommand.TaskID != taskID || service.triggerCommand.IdempotencyKey != "manual-001" {
		t.Fatalf("trigger command = %#v", service.triggerCommand)
	}
}

func TestServerEncodesNonJSONAttemptOutputAsBase64(t *testing.T) {
	executionID := uuid.NewString()
	service := &fakeControlService{
		executionDetail: &task.ExecutionDetail{
			ID: executionID, TaskID: uuid.NewString(), Status: task.StatusSuccess,
			Attempts: []task.ExecutionAttemptRecord{{
				ID: uuid.NewString(), AttemptNo: 1, Status: task.AttemptStatusSuccess,
				Output: []byte{0xff, 0x00},
			}},
			Events: []task.ExecutionEventRecord{{
				ID: 1, EntityType: "execution", EventType: "execution_finished",
				Metadata: []byte(`{}`),
			}},
		},
	}
	server := newTestServer(t, service)
	response := httptest.NewRecorder()
	request := authorizedRequest(http.MethodGet, "/api/v1/executions/"+executionID, nil)

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	var body struct {
		Attempts []struct {
			OutputBase64 string          `json:"output_base64"`
			Output       json.RawMessage `json:"output"`
		} `json:"attempts"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("json.Unmarshal(response) error = %v", err)
	}
	if len(body.Attempts) != 1 || body.Attempts[0].OutputBase64 != "/wA=" || len(body.Attempts[0].Output) != 0 {
		t.Fatalf("attempt response = %#v", body.Attempts)
	}
}

func TestServerMapsServiceErrors(t *testing.T) {
	testCases := []struct {
		name       string
		err        error
		wantStatus int
	}{
		{name: "validation", err: task.ErrInvalidControlInput, wantStatus: http.StatusBadRequest},
		{name: "not found", err: task.ErrExecutionNotFound, wantStatus: http.StatusNotFound},
		{name: "conflict", err: task.ErrIdempotencyConflict, wantStatus: http.StatusConflict},
		{name: "internal", err: errors.New("database password must not leak"), wantStatus: http.StatusInternalServerError},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			executionID := uuid.NewString()
			service := &fakeControlService{executionDetailErr: testCase.err}
			server := newTestServer(t, service)
			response := httptest.NewRecorder()
			request := authorizedRequest(http.MethodGet, "/api/v1/executions/"+executionID, nil)

			server.Handler().ServeHTTP(response, request)

			if response.Code != testCase.wantStatus {
				t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
			}
			if testCase.wantStatus == http.StatusInternalServerError && strings.Contains(response.Body.String(), "database password") {
				t.Fatal("internal error leaked to client")
			}
		})
	}
}
