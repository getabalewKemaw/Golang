package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	httpadapter "orderflow/internal/adapters/inbound/http"
	"orderflow/internal/adapters/outbound/broker"
	"orderflow/internal/adapters/outbound/memory"
	"orderflow/internal/adapters/outbound/payment"
	"orderflow/internal/adapters/outbound/postgres"
	"orderflow/internal/config"
	"orderflow/internal/core/application"
	"orderflow/internal/core/ports"
)

// Application holds the wired HTTP handler and resource cleanup hook built by the composition root.
type Application struct {
	HTTPHandler http.Handler
	Close       func()
}

// BuildApplication wires concrete outbound adapters into core use cases and inbound HTTP handlers.
func BuildApplication(ctx context.Context, cfg config.Config, logger *slog.Logger) (*Application, error) {
	var (
		orderRepository     ports.OrderRepository
		inventoryRepository ports.InventoryRepository
		transactionManager  ports.TransactionManager
		cleanup             = func() {}
	)

	if cfg.DatabaseURL != "" {
		pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
		if err != nil {
			return nil, fmt.Errorf("connect postgres: %w", err)
		}
		cleanup = pool.Close

		if err := postgres.EnsureSchema(ctx, pool); err != nil {
			pool.Close()
			return nil, fmt.Errorf("ensure postgres schema: %w", err)
		}

		pgInventory := postgres.NewInventoryRepository(pool)
		_ = pgInventory.Seed(ctx, "KEYBOARD-01", 10)
		_ = pgInventory.Seed(ctx, "MOUSE-01", 5)

		orderRepository = postgres.NewOrderRepository(pool)
		inventoryRepository = pgInventory
		transactionManager = postgres.NewTransactionManager(pool)
		logger.Info("storage adapter configured", "mode", "postgres")
	} else {
		memInventory := memory.NewInventoryRepository()
		memInventory.Seed("KEYBOARD-01", 10)
		memInventory.Seed("MOUSE-01", 5)

		orderRepository = memory.NewOrderRepository()
		inventoryRepository = memInventory
		transactionManager = memory.NewTransactionManager()
		logger.Info("storage adapter configured", "mode", "memory")
	}

	var paymentGateway ports.PaymentGateway
	if cfg.PaymentURL != "" {
		paymentGateway = payment.NewHTTPGateway(cfg.PaymentURL, cfg.PaymentTimeout)
		logger.Info("payment adapter configured", "mode", "http", "url", cfg.PaymentURL)
	} else {
		paymentGateway = memory.NewPaymentGateway(false)
		logger.Info("payment adapter configured", "mode", "memory")
	}

	eventPublisher := broker.NewStructuredEventPublisher(logger, cfg.EventTopic)

	orderUseCases := application.NewOrderService(
		orderRepository,
		inventoryRepository,
		paymentGateway,
		eventPublisher,
		transactionManager,
	)

	router := http.NewServeMux()
	router.HandleFunc("GET /health", func(responseWriter http.ResponseWriter, request *http.Request) {
		responseWriter.Header().Set("Content-Type", "application/json")
		responseWriter.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(responseWriter).Encode(map[string]string{
			"status":  "ok",
			"service": "orderflow",
		})
	})

	orderHandler := httpadapter.NewOrderHandler(orderUseCases, logger)
	orderHandler.RegisterRoutes(router)

	return &Application{
		HTTPHandler: httpadapter.ObservabilityMiddleware(logger, router),
		Close:       cleanup,
	}, nil
}
