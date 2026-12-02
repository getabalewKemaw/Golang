package tests

import (
	"context"
	"errors"
	"testing"

	"orderflow/internal/adapters/outbound/memory"
	"orderflow/internal/core/application"
	"orderflow/internal/core/domain"
	"orderflow/internal/core/ports"
)

func setupTestOrderService(shouldDeclinePayment bool) (
	*application.OrderService,
	*memory.OrderRepository,
	*memory.InventoryRepository,
	*memory.EventPublisher,
) {
	orderRepository := memory.NewOrderRepository()
	inventoryRepository := memory.NewInventoryRepository()
	inventoryRepository.Seed("KEYBOARD-01", 10)
	paymentGateway := memory.NewPaymentGateway(shouldDeclinePayment)
	eventPublisher := memory.NewEventPublisher()
	transactionManager := memory.NewTransactionManager()

	service := application.NewOrderService(
		orderRepository,
		inventoryRepository,
		paymentGateway,
		eventPublisher,
		transactionManager,
	)
	return service, orderRepository, inventoryRepository, eventPublisher
}

func TestOrderServiceCreatePayAndCancelFlows(t *testing.T) {
	ctx := context.Background()
	service, _, inventoryRepository, eventPublisher := setupTestOrderService(false)

	createdOrder, err := service.CreateOrder(ctx, ports.CreateOrderInput{
		OrderID:    "ord-200",
		CustomerID: "cust-200",
		Items:      []ports.OrderItemInput{{SKU: "KEYBOARD-01", Quantity: 4, UnitPriceCents: 2500}},
	})
	if err != nil {
		t.Fatalf("create order failed: %v", err)
	}
	if createdOrder.Status != domain.StatusConfirmed || createdOrder.TotalCents != 10000 {
		t.Fatalf("unexpected order state: %+v", createdOrder)
	}

	stock, _ := inventoryRepository.FindBySKU(ctx, "KEYBOARD-01")
	if stock.Available != 6 || stock.Reserved != 4 {
		t.Fatalf("expected available=6 reserved=4, got %+v", stock)
	}

	// Cancel confirmed order releases reserved stock.
	cancelledOrder, err := service.CancelOrder(ctx, "ord-200")
	if err != nil {
		t.Fatalf("cancel order failed: %v", err)
	}
	if cancelledOrder.Status != domain.StatusCancelled {
		t.Fatalf("expected CANCELLED, got %s", cancelledOrder.Status)
	}

	stockAfterCancel, _ := inventoryRepository.FindBySKU(ctx, "KEYBOARD-01")
	if stockAfterCancel.Available != 10 || stockAfterCancel.Reserved != 0 {
		t.Fatalf("expected released stock 10/0, got %+v", stockAfterCancel)
	}

	if len(eventPublisher.Events()) != 2 {
		t.Fatalf("expected 2 published events, got %d", len(eventPublisher.Events()))
	}
}

func TestOrderServicePaymentDeclinedKeepsOrderConfirmed(t *testing.T) {
	ctx := context.Background()
	service, _, _, _ := setupTestOrderService(true)

	_, err := service.CreateOrder(ctx, ports.CreateOrderInput{
		OrderID:    "ord-201",
		CustomerID: "cust-201",
		Items:      []ports.OrderItemInput{{SKU: "KEYBOARD-01", Quantity: 1, UnitPriceCents: 4500}},
	})
	if err != nil {
		t.Fatalf("create order failed: %v", err)
	}

	if _, payErr := service.PayOrder(ctx, "ord-201"); !errors.Is(payErr, ports.ErrPaymentDeclined) {
		t.Fatalf("expected ErrPaymentDeclined, got %v", payErr)
	}

	fetchedOrder, err := service.GetOrder(ctx, "ord-201")
	if err != nil {
		t.Fatalf("get order failed: %v", err)
	}
	if fetchedOrder.Status != domain.StatusConfirmed {
		t.Fatalf("expected order to remain CONFIRMED after declined payment, got %s", fetchedOrder.Status)
	}
}
