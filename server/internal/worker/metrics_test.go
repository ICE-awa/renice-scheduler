package worker

import (
	"testing"

	sharedmetrics "github.com/ICE-awa/renice-scheduler/shared/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

func TestSchedulerConnectionGaugeHandlesOverlappingStreams(t *testing.T) {
	workerMetrics := sharedmetrics.NewWorkerMetrics()
	server := NewServerWithExecutorAndMetrics(
		"worker-test",
		ExecutorFunc(defaultExecute),
		workerMetrics,
	)

	server.schedulerConnected()
	server.schedulerConnected()
	server.schedulerDisconnected()

	if got := gatherGaugeValue(
		t,
		workerMetrics.Registry(),
		"renice_worker_scheduler_connected",
	); got != 1 {
		t.Fatalf("connected gauge after one stream remains = %v, want 1", got)
	}

	server.schedulerDisconnected()
	if got := gatherGaugeValue(
		t,
		workerMetrics.Registry(),
		"renice_worker_scheduler_connected",
	); got != 0 {
		t.Fatalf("connected gauge after all streams close = %v, want 0", got)
	}
}

func TestWorkerReadinessRequiresRegistrationAndSchedulerConnection(t *testing.T) {
	server := NewServerWithExecutor(
		"worker-test",
		ExecutorFunc(defaultExecute),
	)

	if server.Ready() {
		t.Fatal("new worker must not be ready")
	}

	server.SetRegistered(true)
	if server.Ready() {
		t.Fatal("registered worker without scheduler stream must not be ready")
	}

	server.schedulerConnected()
	if !server.Ready() {
		t.Fatal("registered worker with scheduler stream must be ready")
	}

	server.SetRegistered(false)
	if server.Ready() {
		t.Fatal("worker with a lost etcd registration must not be ready")
	}

	server.SetRegistered(true)
	server.schedulerDisconnected()
	if server.Ready() {
		t.Fatal("worker without scheduler stream must not be ready")
	}
}

func gatherGaugeValue(
	t *testing.T,
	gatherer prometheus.Gatherer,
	name string,
) float64 {
	t.Helper()

	families, err := gatherer.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	for _, family := range families {
		if family.GetName() != name || len(family.Metric) == 0 {
			continue
		}
		return family.Metric[0].GetGauge().GetValue()
	}

	t.Fatalf("metric %q not found", name)
	return 0
}
