package ports

import (
	"context"
	"time"

	"orderflow/internal/core/domain"
)

// OrderRepository is the outbound port for persisting and loading orders.
type OrderRepository interface {
	Save(ctx context.Context, order *domain.Order) error
	FindByID(ctx context.Context, orderID string) (*domain.Order, error)
}

// InventoryRepository is the outbound port for reading and updating product stock.
type InventoryRepository interface {
	FindBySKU(ctx context.Context, sku string) (*domain.InventoryItem, error)
	Save(ctx context.Context, inventoryItem *domain.InventoryItem) error
}

// PaymentGateway is the outbound port for charging an order through an external provider.
type PaymentGateway interface {
	Charge(ctx context.Context, orderID string, amountCents int64) (transactionID string, err error)
}

// OrderEvent represents a business lifecycle event emitted by application workflows.
type OrderEvent struct {
	Type       string
	OrderID    string
	CustomerID string
	TotalCents int64
	OccurredAt time.Time
}

// EventPublisher is the outbound port for publishing order lifecycle events.
type EventPublisher interface {
	PublishOrderEvent(ctx context.Context, event OrderEvent) error
}

// TransactionManager runs multi-repository operations atomically without leaking SQL types into core.
type TransactionManager interface {
	WithinTransaction(ctx context.Context, operation func(transactionContext context.Context) error) error
}
