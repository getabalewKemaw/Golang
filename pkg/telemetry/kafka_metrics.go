package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
)

var (
	// KafkaProducerMessagesTotal counts published records partitioned by topic and status (success, error).
	KafkaProducerMessagesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "task_manager",
			Subsystem: "kafka_producer",
			Name:      "messages_total",
			Help:      "Total number of Kafka records published.",
		},
		[]string{"topic", "status"},
	)

	// KafkaProducerLatencySeconds measures publish duration in seconds.
	KafkaProducerLatencySeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "task_manager",
			Subsystem: "kafka_producer",
			Name:      "latency_seconds",
			Help:      "Histogram of Kafka publish latency in seconds.",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5},
		},
		[]string{"topic"},
	)

	// KafkaConsumerMessagesTotal counts processed records by topic and status (success, retry, error).
	KafkaConsumerMessagesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "task_manager",
			Subsystem: "kafka_consumer",
			Name:      "messages_total",
			Help:      "Total number of Kafka records processed by consumer.",
		},
		[]string{"topic", "status"},
	)

	// KafkaConsumerDurationSeconds measures event handler duration in seconds.
	KafkaConsumerDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "task_manager",
			Subsystem: "kafka_consumer",
			Name:      "duration_seconds",
			Help:      "Histogram of Kafka consumer processing duration in seconds.",
			Buckets:   []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
		},
		[]string{"topic"},
	)

	// KafkaOutboxPendingTotal tracks the number of unpublished outbox records.
	KafkaOutboxPendingTotal = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "task_manager",
			Subsystem: "kafka_outbox",
			Name:      "pending_total",
			Help:      "Current count of unpublished rows waiting in the transactional outbox table.",
		},
	)

	// KafkaOutboxOldestAgeSeconds tracks how old the oldest unpublished outbox record is.
	KafkaOutboxOldestAgeSeconds = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "task_manager",
			Subsystem: "kafka_outbox",
			Name:      "oldest_age_seconds",
			Help:      "Age in seconds of the oldest pending record in the transactional outbox.",
		},
	)

	// KafkaDLTMessagesTotal counts records routed to Dead-Letter Topics.
	KafkaDLTMessagesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "task_manager",
			Subsystem: "kafka_dlt",
			Name:      "messages_total",
			Help:      "Total number of poison or exhausted records sent to dead-letter topics.",
		},
		[]string{"topic", "reason"},
	)
)

func init() {
	prometheus.MustRegister(
		KafkaProducerMessagesTotal,
		KafkaProducerLatencySeconds,
		KafkaConsumerMessagesTotal,
		KafkaConsumerDurationSeconds,
		KafkaOutboxPendingTotal,
		KafkaOutboxOldestAgeSeconds,
		KafkaDLTMessagesTotal,
	)
}
