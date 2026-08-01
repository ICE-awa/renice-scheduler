package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetricsHTTPHandlerSeparatesLivenessAndReadiness(t *testing.T) {
	ready := false
	handler := newHTTPHandler(
		NewWorkerMetrics().Registry(),
		func() bool { return ready },
	)

	liveResponse := httptest.NewRecorder()
	handler.ServeHTTP(
		liveResponse,
		httptest.NewRequest(http.MethodGet, "/livez", nil),
	)
	if liveResponse.Code != http.StatusOK {
		t.Fatalf("GET /livez status = %d, want %d", liveResponse.Code, http.StatusOK)
	}

	readyResponse := httptest.NewRecorder()
	handler.ServeHTTP(
		readyResponse,
		httptest.NewRequest(http.MethodGet, "/readyz", nil),
	)
	if readyResponse.Code != http.StatusServiceUnavailable {
		t.Fatalf(
			"GET /readyz before ready status = %d, want %d",
			readyResponse.Code,
			http.StatusServiceUnavailable,
		)
	}

	ready = true
	readyResponse = httptest.NewRecorder()
	handler.ServeHTTP(
		readyResponse,
		httptest.NewRequest(http.MethodGet, "/readyz", nil),
	)
	if readyResponse.Code != http.StatusOK {
		t.Fatalf(
			"GET /readyz after ready status = %d, want %d",
			readyResponse.Code,
			http.StatusOK,
		)
	}
}

func TestRunHTTPServerStopsWhenContextIsAlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := RunHTTPServer(
		ctx,
		"127.0.0.1:0",
		NewSchedulerMetrics().Registry(),
	); err != nil {
		t.Fatalf("RunHTTPServer() error = %v", err)
	}
}

func TestSchedulerMetricsUseIndependentRegistries(t *testing.T) {
	first := NewSchedulerMetrics()
	second := NewSchedulerMetrics()

	first.SetLeader(true)
	first.SetRegisteredWorkers(3)
	first.RecordDispatch(DispatchOutcomeAccepted)
	first.RecordRecovery(
		RecoveryReasonExecutionTimeout,
		RecoveryOutcomeRetryScheduled,
	)

	if got := testutil.ToFloat64(first.leader); got != 1 {
		t.Fatalf("leader = %v, want 1", got)
	}
	if got := testutil.ToFloat64(first.registeredWorkers); got != 3 {
		t.Fatalf("registered workers = %v, want 3", got)
	}
	if got := testutil.ToFloat64(
		first.dispatchTotal.WithLabelValues(DispatchOutcomeAccepted),
	); got != 1 {
		t.Fatalf("accepted dispatch total = %v, want 1", got)
	}
	if got := testutil.ToFloat64(second.leader); got != 0 {
		t.Fatalf("second registry leader = %v, want 0", got)
	}
}

func TestWorkerMetricsRecordTaskAndConnection(t *testing.T) {
	m := NewWorkerMetrics()

	m.SetSchedulerConnected(true)
	m.ObserveTask(WorkerTaskOutcomeCompleted, 250*time.Millisecond)

	if got := testutil.ToFloat64(m.schedulerConnected); got != 1 {
		t.Fatalf("scheduler connected = %v, want 1", got)
	}
	if got := testutil.ToFloat64(
		m.tasksTotal.WithLabelValues(WorkerTaskOutcomeCompleted),
	); got != 1 {
		t.Fatalf("completed tasks total = %v, want 1", got)
	}

	m.SetSchedulerConnected(false)
	if got := testutil.ToFloat64(m.schedulerConnected); got != 0 {
		t.Fatalf("scheduler connected = %v, want 0", got)
	}
}
