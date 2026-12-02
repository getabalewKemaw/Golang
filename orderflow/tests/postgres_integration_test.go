//go:build integration

package tests

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"orderflow/internal/adapters/outbound/broker"
	"orderflow/internal/adapters/outbound/memory"
	"orderflow/internal/adapters/outbound/postgres"
	"orderflow/internal/core/application"
	"orderflow/internal/core/ports"
)

func TestPostgresAtomicRollbackIntegration(t *testing.T) {
	databaseURL := os.Getenv("ORDERFLOW_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("ORDERFLOW_DATABASE_URL is not set; skipping integration test")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	if err := postgres.EnsureSchema(ctx, pool); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}

	inventoryRepository := postgres.NewInventoryRepository(pool)
	if err := inventoryRepository.Seed(ctx, "IT-KEYBOARD", 10); err != nil {
		t.Fatalf("seed keyboard: %v", err)
	}
	if err := inventoryRepository.Seed(ctx, "IT-MOUSE", 1); err != nil {
		t.Fatalf("seed mouse: %v", err)
	}

	orderRepository := postgres.NewOrderRepository(pool)
	transactionManager := postgres.NewTransactionManager(pool)
	service := application.NewOrderService(
		orderRepository,
		inventoryRepository,
		memory.NewPaymentGateway(false),
		broker.NewStructuredEventPublisher(nil, "order-events"),
		transactionManager,
	)

	// Force failure on 2nd item after 1st item succeeds -> Postgres transaction must roll back 1st item.
	failedOrderID := fmt.Sprintf("ord-it-%d", time.Now().UnixNano())
	_, createErr := service.CreateOrder(ctx, ports.CreateOrderInput{
		OrderID:    failedOrderID,
		CustomerID: "cust-it",
		Items: []ports.OrderItemInput{
			{SKU: "IT-KEYBOARD", Quantity: 4, UnitPriceCents: 1000},
			{SKU: "IT-MOUSE", Quantity: 5, UnitPriceCents: 500},
		},
	})
	if createErr == nil {
		t.Fatal("expected error due to insufficient stock on IT-MOUSE")
	}

	stock, err := inventoryRepository.FindBySKU(ctx, "IT-KEYBOARD")
	if err != nil {
		t.Fatalf("query IT-KEYBOARD: %v", err)
	}
	if stock.Available != 10 || stock.Reserved != 0 {
		t.Fatalf("expected atomic rollback leaving IT-KEYBOARD at 10/0, got avail=%d reserved=%d",
			stock.Available, stock.Reserved)
	}
}
