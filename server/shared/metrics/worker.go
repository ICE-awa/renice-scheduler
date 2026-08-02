package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	WorkerTaskOutcomeCompleted = "completed"
	WorkerTaskOutcomeFailed    = "failed"
	WorkerTaskOutcomeTimeout   = "timeout"
	WorkerTaskOutcomeCancelled = "cancelled"
)

var workerTaskOutcomes = []string{
	WorkerTaskOutcomeCompleted,
	WorkerTaskOutcomeFailed,
	WorkerTaskOutcomeTimeout,
	WorkerTaskOutcomeCancelled,
}

var taskDurationBuckets = []float64{
	0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1,
	2.5, 5, 10, 30, 60, 120, 300,
}

type WorkerMetrics struct {
	registry           *prometheus.Registry
	schedulerConnected prometheus.Gauge
	tasksTotal         *prometheus.CounterVec
	taskDuration       *prometheus.HistogramVec
}

func NewWorkerMetrics() *WorkerMetrics {
	registry := prometheus.NewRegistry()

	m := &WorkerMetrics{
		registry: registry,
		schedulerConnected: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "renice",
			Subsystem: "worker",
			Name:      "scheduler_connected",
			Help:      "Whether this worker has at least one active scheduler stream.",
		}),
		tasksTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "renice",
			Subsystem: "worker",
			Name:      "tasks_total",
			Help:      "Number of tasks executed by final outcome.",
		}, []string{"outcome"}),
		taskDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "renice",
			Subsystem: "worker",
			Name:      "task_duration_seconds",
			Help:      "Task execution duration in seconds by final outcome.",
			Buckets:   taskDurationBuckets,
		}, []string{"outcome"}),
	}

	registry.MustRegister(
		prometheus.NewGoCollector(),
		prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}),
		m.schedulerConnected,
		m.tasksTotal,
		m.taskDuration,
	)

	for _, outcome := range workerTaskOutcomes {
		m.tasksTotal.WithLabelValues(outcome)
		m.taskDuration.WithLabelValues(outcome)
	}

	return m
}

func (m *WorkerMetrics) Registry() *prometheus.Registry {
	return m.registry
}

func (m *WorkerMetrics) SetSchedulerConnected(connected bool) {
	if connected {
		m.schedulerConnected.Set(1)
		return
	}
	m.schedulerConnected.Set(0)
}

func (m *WorkerMetrics) ObserveTask(outcome string, duration time.Duration) {
	m.tasksTotal.WithLabelValues(outcome).Inc()
	m.taskDuration.WithLabelValues(outcome).Observe(duration.Seconds())
}
