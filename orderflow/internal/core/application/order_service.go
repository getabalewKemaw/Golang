package application

import (
	"context"
	"fmt"
	"time"

	"orderflow/internal/core/domain"
	"orderflow/internal/core/ports"
)

// OrderService orchestrates order workflows using domain rules and outbound ports.
type OrderService struct {
	orderRepository     ports.OrderRepository
	inventoryRepository ports.InventoryRepository
	paymentGateway      ports.PaymentGateway
	eventPublisher      ports.EventPublisher
	transactionManager  ports.TransactionManager
}

// NewOrderService constructs an OrderService with explicit outbound port dependencies.
func NewOrderService(
	orderRepository ports.OrderRepository,
	inventoryRepository ports.InventoryRepository,
	paymentGateway ports.PaymentGateway,
	eventPublisher ports.EventPublisher,
	transactionManager ports.TransactionManager,
) *OrderService {
	return &OrderService{
		orderRepository:     orderRepository,
		inventoryRepository: inventoryRepository,
		paymentGateway:      paymentGateway,
		eventPublisher:      eventPublisher,
		transactionManager:  transactionManager,
	}
}

// CreateOrder validates the order, reserves stock for each item, confirms the order, and emits an event.
func (service *OrderService) CreateOrder(ctx context.Context, input ports.CreateOrderInput) (*domain.Order, error) {
	domainItems := make([]domain.OrderItem, 0, len(input.Items))
	for _, itemInput := range input.Items {
		domainItems = append(domainItems, domain.OrderItem{
			SKU:            itemInput.SKU,
			Quantity:       itemInput.Quantity,
			UnitPriceCents: itemInput.UnitPriceCents,
		})
	}

	now := time.Now().UTC()
	order, err := domain.NewOrder(input.OrderID, input.CustomerID, domainItems, now)
	if err != nil {
		return nil, err
	}

	transactionErr := service.transactionManager.WithinTransaction(ctx, func(transactionContext context.Context) error {
		for _, orderItem := range order.Items {
			inventoryItem, findErr := service.inventoryRepository.FindBySKU(transactionContext, orderItem.SKU)
			if findErr != nil {
				return fmt.Errorf("lookup stock for %s: %w", orderItem.SKU, findErr)
			}
			if reserveErr := inventoryItem.Reserve(orderItem.Quantity); reserveErr != nil {
				return fmt.Errorf("reserve stock for %s: %w", orderItem.SKU, reserveErr)
			}
			if saveStockErr := service.inventoryRepository.Save(transactionContext, inventoryItem); saveStockErr != nil {
				return fmt.Errorf("save stock for %s: %w", orderItem.SKU, saveStockErr)
			}
		}

		if confirmErr := order.Confirm(time.Now().UTC()); confirmErr != nil {
			return confirmErr
		}
		if saveOrderErr := service.orderRepository.Save(transactionContext, order); saveOrderErr != nil {
			return saveOrderErr
		}
		return nil
	})
	if transactionErr != nil {
		return nil, transactionErr
	}

	_ = service.eventPublisher.PublishOrderEvent(ctx, ports.OrderEvent{
		Type:       "OrderConfirmed",
		OrderID:    order.ID,
		CustomerID: order.CustomerID,
		TotalCents: order.TotalCents,
		OccurredAt: order.UpdatedAt,
	})

	return order, nil
}

// PayOrder verifies payment eligibility, charges the payment gateway, and marks the order Paid.
func (service *OrderService) PayOrder(ctx context.Context, orderID string) (*domain.Order, error) {
	order, err := service.orderRepository.FindByID(ctx, orderID)
	if err != nil {
		return nil, err
	}

	if !order.Status.CanTransitionTo(domain.StatusPaid) {
		return nil, fmt.Errorf("%w: %s -> %s", domain.ErrInvalidTransition, order.Status, domain.StatusPaid)
	}

	if _, chargeErr := service.paymentGateway.Charge(ctx, order.ID, order.TotalCents); chargeErr != nil {
		return nil, chargeErr
	}

	if markErr := order.MarkPaid(time.Now().UTC()); markErr != nil {
		return nil, markErr
	}

	if saveErr := service.orderRepository.Save(ctx, order); saveErr != nil {
		return nil, saveErr
	}

	_ = service.eventPublisher.PublishOrderEvent(ctx, ports.OrderEvent{
		Type:       "OrderPaid",
		OrderID:    order.ID,
		CustomerID: order.CustomerID,
		TotalCents: order.TotalCents,
		OccurredAt: order.UpdatedAt,
	})

	return order, nil
}

// CancelOrder cancels a Draft or Confirmed order and releases any reserved inventory stock.
func (service *OrderService) CancelOrder(ctx context.Context, orderID string) (*domain.Order, error) {
	var cancelledOrder *domain.Order

	transactionErr := service.transactionManager.WithinTransaction(ctx, func(transactionContext context.Context) error {
		order, findErr := service.orderRepository.FindByID(transactionContext, orderID)
		if findErr != nil {
			return findErr
		}

		wasConfirmed := order.Status == domain.StatusConfirmed
		if cancelErr := order.Cancel(time.Now().UTC()); cancelErr != nil {
			return cancelErr
		}

		if wasConfirmed {
			for _, orderItem := range order.Items {
				inventoryItem, stockErr := service.inventoryRepository.FindBySKU(transactionContext, orderItem.SKU)
				if stockErr != nil {
					return stockErr
				}
				if releaseErr := inventoryItem.Release(orderItem.Quantity); releaseErr != nil {
					return releaseErr
				}
				if saveStockErr := service.inventoryRepository.Save(transactionContext, inventoryItem); saveStockErr != nil {
					return saveStockErr
				}
			}
		}

		if saveOrderErr := service.orderRepository.Save(transactionContext, order); saveOrderErr != nil {
			return saveOrderErr
		}
		cancelledOrder = order
		return nil
	})
	if transactionErr != nil {
		return nil, transactionErr
	}

	_ = service.eventPublisher.PublishOrderEvent(ctx, ports.OrderEvent{
		Type:       "OrderCancelled",
		OrderID:    cancelledOrder.ID,
		CustomerID: cancelledOrder.CustomerID,
		TotalCents: cancelledOrder.TotalCents,
		OccurredAt: cancelledOrder.UpdatedAt,
	})

	return cancelledOrder, nil
}

// GetOrder loads a single order by ID.
func (service *OrderService) GetOrder(ctx context.Context, orderID string) (*domain.Order, error) {
	return service.orderRepository.FindByID(ctx, orderID)
}
