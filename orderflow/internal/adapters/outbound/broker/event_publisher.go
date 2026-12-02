package broker

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"orderflow/internal/core/ports"
)

// eventEnvelope defines the serialized wire contract emitted to downstream consumers.
type eventEnvelope struct {
	EventType  string `json:"event_type"`
	OrderID    string `json:"order_id"`
	CustomerID string `json:"customer_id"`
	TotalCents int64  `json:"total_cents"`
	OccurredAt string `json:"occurred_at"`
}

// StructuredEventPublisher implements ports.EventPublisher by serializing events
// into a broker-ready JSON envelope and emitting them via structured logging.
type StructuredEventPublisher struct {
	logger *slog.Logger
	topic  string
}

// NewStructuredEventPublisher constructs an outbound event broker adapter.
func NewStructuredEventPublisher(logger *slog.Logger, topic string) *StructuredEventPublisher {
	return &StructuredEventPublisher{
		logger: logger,
		topic:  topic,
	}
}

func (publisher *StructuredEventPublisher) PublishOrderEvent(_ context.Context, event ports.OrderEvent) error {
	envelope := eventEnvelope{
		EventType:  event.Type,
		OrderID:    event.OrderID,
		CustomerID: event.CustomerID,
		TotalCents: event.TotalCents,
		OccurredAt: event.OccurredAt.UTC().Format(time.RFC3339),
	}

	rawPayload, err := json.Marshal(envelope)
	if err != nil {
		return err
	}

	if publisher.logger != nil {
		publisher.logger.Info("order event published",
			"topic", publisher.topic,
			"key", event.OrderID,
			"payload", string(rawPayload),
		)
	}
	return nil
}
