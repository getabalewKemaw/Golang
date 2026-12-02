package ports

import (
	"context"

	"orderflow/internal/core/domain"
)

// OrderItemInput carries line item inputs into the CreateOrder use case.
type OrderItemInput struct {
	SKU            string
	Quantity       int
	UnitPriceCents int64
}

// CreateOrderInput defines the command payload for creating and confirming an order.
type CreateOrderInput struct {
	OrderID    string
	CustomerID string
	Items      []OrderItemInput
}

// OrderUseCases is the inbound port exposing application workflows to driving adapters (HTTP, CLI).
type OrderUseCases interface {
	CreateOrder(ctx context.Context, input CreateOrderInput) (*domain.Order, error)
	PayOrder(ctx context.Context, orderID string) (*domain.Order, error)
	CancelOrder(ctx context.Context, orderID string) (*domain.Order, error)
	GetOrder(ctx context.Context, orderID string) (*domain.Order, error)
}
