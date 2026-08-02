package metrics

import "github.com/prometheus/client_golang/prometheus"

const (
	DispatchOutcomeAccepted           = "accepted"
	DispatchOutcomeRejected           = "rejected"
	DispatchOutcomeAckTimeout         = "ack_timeout"
	DispatchOutcomeWorkerDisconnected = "worker_disconnected"
	DispatchOutcomeCanceled           = "canceled"
	DispatchOutcomeError              = "error"

	RecoveryReasonAckTimeout       = "ack_timeout"
	RecoveryReasonExecutionTimeout = "execution_timeout"
	RecoveryReasonUnknown          = "unknown"

	RecoveryOutcomeRetryScheduled = "retry_scheduled"
	RecoveryOutcomeTerminal       = "terminal"
	RecoveryOutcomeError          = "error"
)

var dispatchOutcomes = []string{
	DispatchOutcomeAccepted,
	DispatchOutcomeRejected,
	DispatchOutcomeAckTimeout,
	DispatchOutcomeWorkerDisconnected,
	DispatchOutcomeCanceled,
	DispatchOutcomeError,
}

var recoveryReasons = []string{
	RecoveryReasonAckTimeout,
	RecoveryReasonExecutionTimeout,
	RecoveryReasonUnknown,
}

var recoveryOutcomes = []string{
	RecoveryOutcomeRetryScheduled,
	RecoveryOutcomeTerminal,
	RecoveryOutcomeError,
}

type SchedulerMetrics struct {
	registry          *prometheus.Registry
	leader            prometheus.Gauge
	registeredWorkers prometheus.Gauge
	dispatchTotal     *prometheus.CounterVec
	recoveryTotal     *prometheus.CounterVec
}

func NewSchedulerMetrics() *SchedulerMetrics {
	registry := prometheus.NewRegistry()

	m := &SchedulerMetrics{
		registry: registry,
		leader: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "renice",
			Subsystem: "scheduler",
			Name:      "leader",
			Help:      "Whether this scheduler process currently owns the leader lease.",
		}),
		registeredWorkers: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "renice",
			Subsystem: "scheduler",
			Name:      "registered_workers",
			Help:      "Number of workers currently connected to this scheduler process.",
		}),
		dispatchTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "renice",
			Subsystem: "scheduler",
			Name:      "dispatch_total",
			Help:      "Number of claimed executions dispatched by outcome.",
		}, []string{"outcome"}),
		recoveryTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "renice",
			Subsystem: "scheduler",
			Name:      "recovery_total",
			Help:      "Number of expired execution attempts recovered by reason and outcome.",
		}, []string{"reason", "outcome"}),
	}

	registry.MustRegister(
		prometheus.NewGoCollector(),
		prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}),
		m.leader,
		m.registeredWorkers,
		m.dispatchTotal,
		m.recoveryTotal,
	)

	for _, outcome := range dispatchOutcomes {
		m.dispatchTotal.WithLabelValues(outcome)
	}
	for _, reason := range recoveryReasons {
		for _, outcome := range recoveryOutcomes {
			m.recoveryTotal.WithLabelValues(reason, outcome)
		}
	}

	return m
}

func (m *SchedulerMetrics) Registry() *prometheus.Registry {
	return m.registry
}

func (m *SchedulerMetrics) SetLeader(isLeader bool) {
	if isLeader {
		m.leader.Set(1)
		return
	}
	m.leader.Set(0)
}

func (m *SchedulerMetrics) SetRegisteredWorkers(count int) {
	m.registeredWorkers.Set(float64(count))
}

func (m *SchedulerMetrics) RecordDispatch(outcome string) {
	m.dispatchTotal.WithLabelValues(outcome).Inc()
}

func (m *SchedulerMetrics) RecordRecovery(reason string, outcome string) {
	m.recoveryTotal.WithLabelValues(reason, outcome).Inc()
}
