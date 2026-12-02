package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	httpadapter "orderflow/internal/adapters/inbound/http"
	"orderflow/internal/core/domain"
	"orderflow/internal/core/ports"
)

type stubOrderUseCases struct {
	createFn func(ctx context.Context, input ports.CreateOrderInput) (*domain.Order, error)
	payFn    func(ctx context.Context, orderID string) (*domain.Order, error)
	cancelFn func(ctx context.Context, orderID string) (*domain.Order, error)
	getFn    func(ctx context.Context, orderID string) (*domain.Order, error)
}

func (stub *stubOrderUseCases) CreateOrder(ctx context.Context, input ports.CreateOrderInput) (*domain.Order, error) {
	return stub.createFn(ctx, input)
}
func (stub *stubOrderUseCases) PayOrder(ctx context.Context, orderID string) (*domain.Order, error) {
	return stub.payFn(ctx, orderID)
}
func (stub *stubOrderUseCases) CancelOrder(ctx context.Context, orderID string) (*domain.Order, error) {
	return stub.cancelFn(ctx, orderID)
}
func (stub *stubOrderUseCases) GetOrder(ctx context.Context, orderID string) (*domain.Order, error) {
	return stub.getFn(ctx, orderID)
}

func TestHTTPHandlerStatusMappingAndRequestID(t *testing.T) {
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))

	stub := &stubOrderUseCases{
		createFn: func(_ context.Context, input ports.CreateOrderInput) (*domain.Order, error) {
			now := time.Now().UTC()
			return &domain.Order{
				ID:         input.OrderID,
				CustomerID: input.CustomerID,
				Status:     domain.StatusConfirmed,
				TotalCents: 9000,
				CreatedAt:  now,
				UpdatedAt:  now,
			}, nil
		},
		getFn: func(_ context.Context, _ string) (*domain.Order, error) {
			return nil, ports.ErrOrderNotFound
		},
		payFn: func(_ context.Context, _ string) (*domain.Order, error) {
			return nil, ports.ErrPaymentDeclined
		},
		cancelFn: func(_ context.Context, _ string) (*domain.Order, error) {
			// Simulate unexpected infra failure to confirm internal errors are sanitized.
			return nil, errors.New("pq: password authentication failed for internal db")
		},
	}

	router := http.NewServeMux()
	httpadapter.NewOrderHandler(stub, discardLogger).RegisterRoutes(router)
	serverHandler := httpadapter.ObservabilityMiddleware(discardLogger, router)

	// 1. 201 Created + X-Request-ID preserved
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBufferString(`{"order_id":"ord-1","customer_id":"c1","items":[]}`))
	req.Header.Set("X-Request-ID", "trace-abc-123")
	recorder := httptest.NewRecorder()
	serverHandler.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", recorder.Code)
	}
	if recorder.Header().Get("X-Request-ID") != "trace-abc-123" {
		t.Fatalf("expected X-Request-ID header preserved, got %q", recorder.Header().Get("X-Request-ID"))
	}

	// 2. 404 Not Found
	reqNotFound := httptest.NewRequest(http.MethodGet, "/orders/missing", nil)
	recNotFound := httptest.NewRecorder()
	serverHandler.ServeHTTP(recNotFound, reqNotFound)
	if recNotFound.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", recNotFound.Code)
	}

	// 3. 402 Payment Declined
	reqDeclined := httptest.NewRequest(http.MethodPost, "/orders/ord-1/pay", nil)
	recDeclined := httptest.NewRecorder()
	serverHandler.ServeHTTP(recDeclined, reqDeclined)
	if recDeclined.Code != http.StatusPaymentRequired {
		t.Fatalf("expected 402, got %d", recDeclined.Code)
	}

	// 4. 500 Internal Error does not leak DB error string
	reqInternal := httptest.NewRequest(http.MethodPost, "/orders/ord-1/cancel", nil)
	recInternal := httptest.NewRecorder()
	serverHandler.ServeHTTP(recInternal, reqInternal)
	if recInternal.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", recInternal.Code)
	}
	var errorPayload map[string]string
	_ = json.NewDecoder(recInternal.Body).Decode(&errorPayload)
	if errorPayload["message"] != "an unexpected error occurred" {
		t.Fatalf("unexpected leaked error message: %v", errorPayload)
	}
}
