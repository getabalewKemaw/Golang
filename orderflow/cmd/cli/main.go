package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"orderflow/internal/adapters/outbound/memory"
	"orderflow/internal/adapters/outbound/postgres"
	"orderflow/internal/core/application"
	"orderflow/internal/core/ports"
)

func main() {
	ctx := context.Background()

	var (
		orderRepository     ports.OrderRepository
		inventoryRepository ports.InventoryRepository
		transactionManager  ports.TransactionManager
		cleanup             = func() {}
	)

	databaseURL := os.Getenv("ORDERFLOW_DATABASE_URL")
	if databaseURL != "" {
		pool, err := pgxpool.New(ctx, databaseURL)
		if err != nil {
			log.Fatalf("connect postgres failed: %v", err)
		}
		cleanup = pool.Close

		if err := postgres.EnsureSchema(ctx, pool); err != nil {
			log.Fatalf("ensure schema failed: %v", err)
		}

		pgInventory := postgres.NewInventoryRepository(pool)
		if err := pgInventory.Seed(ctx, "KEYBOARD-01", 10); err != nil {
			log.Fatalf("seed KEYBOARD-01 failed: %v", err)
		}
		if err := pgInventory.Seed(ctx, "MOUSE-01", 1); err != nil {
			log.Fatalf("seed MOUSE-01 failed: %v", err)
		}

		orderRepository = postgres.NewOrderRepository(pool)
		inventoryRepository = pgInventory
		transactionManager = postgres.NewTransactionManager(pool)
		fmt.Println("Adapter mode: PostgreSQL")
	} else {
		memInventory := memory.NewInventoryRepository()
		memInventory.Seed("KEYBOARD-01", 10)
		memInventory.Seed("MOUSE-01", 1)

		orderRepository = memory.NewOrderRepository()
		inventoryRepository = memInventory
		transactionManager = memory.NewTransactionManager()
		fmt.Println("Adapter mode: In-Memory (set ORDERFLOW_DATABASE_URL to test PostgreSQL)")
	}
	defer cleanup()

	paymentGateway := memory.NewPaymentGateway(false)
	eventPublisher := memory.NewEventPublisher()

	// Notice: OrderService and OrderUseCases remain 100% unchanged regardless of adapter choice.
	var orderUseCases ports.OrderUseCases = application.NewOrderService(
		orderRepository,
		inventoryRepository,
		paymentGateway,
		eventPublisher,
		transactionManager,
	)

	orderID := fmt.Sprintf("ord-%d", time.Now().Unix())
	createdOrder, err := orderUseCases.CreateOrder(ctx, ports.CreateOrderInput{
		OrderID:    orderID,
		CustomerID: "cust-500",
		Items: []ports.OrderItemInput{
			{SKU: "KEYBOARD-01", Quantity: 2, UnitPriceCents: 4500},
		},
	})
	if err != nil {
		log.Fatalf("create order failed: %v", err)
	}
	fmt.Printf("Created order: id=%s status=%s total_cents=%d\n", createdOrder.ID, createdOrder.Status, createdOrder.TotalCents)

	paidOrder, err := orderUseCases.PayOrder(ctx, createdOrder.ID)
	if err != nil {
		log.Fatalf("pay order failed: %v", err)
	}
	fmt.Printf("Paid order: id=%s status=%s\n", paidOrder.ID, paidOrder.Status)

	// Atomic Rollback Check:
	// KEYBOARD-01 has 8 available (succeeds), while MOUSE-01 only has 1 available (fails on qty 5).
	// In PostgreSQL mode, the transaction rolls back KEYBOARD-01 so available stays 8.
	_, rollbackErr := orderUseCases.CreateOrder(ctx, ports.CreateOrderInput{
		OrderID:    orderID + "-fail",
		CustomerID: "cust-500",
		Items: []ports.OrderItemInput{
			{SKU: "KEYBOARD-01", Quantity: 3, UnitPriceCents: 4500},
			{SKU: "MOUSE-01", Quantity: 5, UnitPriceCents: 2000},
		},
	})
	fmt.Printf("Expected failure on partial stock order: %v\n", rollbackErr)

	keyboardStock, _ := inventoryRepository.FindBySKU(ctx, "KEYBOARD-01")
	fmt.Printf("KEYBOARD-01 stock after failed order: available=%d reserved=%d\n",
		keyboardStock.Available, keyboardStock.Reserved)
}
