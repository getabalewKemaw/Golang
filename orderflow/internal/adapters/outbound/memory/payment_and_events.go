package memory

import (
	"context"
	"fmt"
	"sync"

	"orderflow/internal/core/ports"
)

// PaymentGateway simulates an external payment provider in memory.
type PaymentGateway struct {
	ShouldDecline bool
}

// NewPaymentGateway creates an in-memory PaymentGateway stub.
func NewPaymentGateway(shouldDecline bool) *PaymentGateway {
	return &PaymentGateway{ShouldDecline: shouldDecline}
}

func (gateway *PaymentGateway) Charge(_ context.Context, orderID string, _ int64) (string, error) {
	if gateway.ShouldDecline {
		return "", ports.ErrPaymentDeclined
	}
	return fmt.Sprintf("txn-%s", orderID), nil
}

// EventPublisher records published events in memory for inspection and testing.
type EventPublisher struct {
	mutex  sync.Mutex
	events []ports.OrderEvent
}

// NewEventPublisher creates an in-memory EventPublisher.
func NewEventPublisher() *EventPublisher {
	return &EventPublisher{}
}

func (publisher *EventPublisher) PublishOrderEvent(_ context.Context, event ports.OrderEvent) error {
	publisher.mutex.Lock()
	defer publisher.mutex.Unlock()

	publisher.events = append(publisher.events, event)
	return nil
}

// Events returns a copy of all published events recorded so far.
func (publisher *EventPublisher) Events() []ports.OrderEvent {
	publisher.mutex.Lock()
	defer publisher.mutex.Unlock()

	copied := make([]ports.OrderEvent, len(publisher.events))
	copy(copied, publisher.events)
	return copied
}
