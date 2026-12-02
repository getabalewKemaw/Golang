package tests

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"orderflow/internal/adapters/outbound/payment"
	"orderflow/internal/core/ports"
)

func TestHTTPPaymentGatewayOutcomes(t *testing.T) {
	ctx := context.Background()

	// 1. Success (200 OK)
	okServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"transaction_id":"tx-999","status":"APPROVED"}`))
	}))
	defer okServer.Close()

	okGateway := payment.NewHTTPGateway(okServer.URL, time.Second)
	txID, err := okGateway.Charge(ctx, "ord-1", 4500)
	if err != nil || txID != "tx-999" {
		t.Fatalf("expected tx-999 and nil error, got tx=%q err=%v", txID, err)
	}

	// 2. Declined (402 Payment Required -> ports.ErrPaymentDeclined)
	declinedServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPaymentRequired)
		_, _ = w.Write([]byte(`{"status":"DECLINED","reason":"insufficient funds"}`))
	}))
	defer declinedServer.Close()

	declinedGateway := payment.NewHTTPGateway(declinedServer.URL, time.Second)
	if _, err := declinedGateway.Charge(ctx, "ord-1", 4500); !errors.Is(err, ports.ErrPaymentDeclined) {
		t.Fatalf("expected ErrPaymentDeclined, got %v", err)
	}

	// 3. Provider Timeout
	slowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(150 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer slowServer.Close()

	timeoutGateway := payment.NewHTTPGateway(slowServer.URL, 30*time.Millisecond)
	if _, err := timeoutGateway.Charge(ctx, "ord-1", 4500); err == nil {
		t.Fatal("expected timeout error from slow payment provider")
	}
}
