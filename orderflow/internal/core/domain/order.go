package domain

import (
	"fmt"
	"strings"
	"time"
)

// OrderStatus represents the lifecycle state of an Order.
type OrderStatus string

const (
	StatusDraft     OrderStatus = "DRAFT"
	StatusConfirmed OrderStatus = "CONFIRMED"
	StatusPaid      OrderStatus = "PAID"
	StatusCancelled OrderStatus = "CANCELLED"
)

// CanTransitionTo enforces valid order state changes.
func (status OrderStatus) CanTransitionTo(nextStatus OrderStatus) bool {
	switch status {
	case StatusDraft:
		return nextStatus == StatusConfirmed || nextStatus == StatusCancelled
	case StatusConfirmed:
		return nextStatus == StatusPaid || nextStatus == StatusCancelled
	default:
		return false
	}
}

// OrderItem is a line item inside an Order.
type OrderItem struct {
	SKU            string
	Quantity       int
	UnitPriceCents int64
}

// Order is the core business entity for customer orders.
type Order struct {
	ID         string
	CustomerID string
	Status     OrderStatus
	Items      []OrderItem
	TotalCents int64
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// NewOrder validates inputs, calculates TotalCents, and initializes a Draft order.
func NewOrder(orderID, customerID string, items []OrderItem, currentTime time.Time) (*Order, error) {
	if strings.TrimSpace(orderID) == "" || strings.TrimSpace(customerID) == "" {
		return nil, fmt.Errorf("%w: id and customer_id are required", ErrInvalidOrder)
	}
	if len(items) == 0 {
		return nil, ErrEmptyOrder
	}

	var totalCents int64
	validatedItems := make([]OrderItem, 0, len(items))
	for _, item := range items {
		trimmedSKU := strings.TrimSpace(item.SKU)
		if trimmedSKU == "" || item.Quantity <= 0 || item.UnitPriceCents < 0 {
			return nil, fmt.Errorf("%w: invalid item %q", ErrInvalidOrder, item.SKU)
		}
		totalCents += int64(item.Quantity) * item.UnitPriceCents
		validatedItems = append(validatedItems, OrderItem{
			SKU:            trimmedSKU,
			Quantity:       item.Quantity,
			UnitPriceCents: item.UnitPriceCents,
		})
	}

	timestamp := currentTime.UTC()
	return &Order{
		ID:         orderID,
		CustomerID: customerID,
		Status:     StatusDraft,
		Items:      validatedItems,
		TotalCents: totalCents,
		CreatedAt:  timestamp,
		UpdatedAt:  timestamp,
	}, nil
}

// Confirm transitions a Draft order to Confirmed.
func (order *Order) Confirm(currentTime time.Time) error {
	if len(order.Items) == 0 {
		return ErrEmptyOrder
	}
	if !order.Status.CanTransitionTo(StatusConfirmed) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, order.Status, StatusConfirmed)
	}
	order.Status = StatusConfirmed
	order.UpdatedAt = currentTime.UTC()
	return nil
}

// MarkPaid transitions a Confirmed order to Paid.
func (order *Order) MarkPaid(currentTime time.Time) error {
	if !order.Status.CanTransitionTo(StatusPaid) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, order.Status, StatusPaid)
	}
	order.Status = StatusPaid
	order.UpdatedAt = currentTime.UTC()
	return nil
}

// Cancel transitions a Draft or Confirmed order to Cancelled.
func (order *Order) Cancel(currentTime time.Time) error {
	if !order.Status.CanTransitionTo(StatusCancelled) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, order.Status, StatusCancelled)
	}
	order.Status = StatusCancelled
	order.UpdatedAt = currentTime.UTC()
	return nil
}
