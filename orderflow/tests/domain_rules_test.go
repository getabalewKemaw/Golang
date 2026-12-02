package tests

import (
	"errors"
	"testing"
	"time"

	"orderflow/internal/core/domain"
)

func TestDomainOrderLifecycleAndInvariants(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	if _, err := domain.NewOrder("", "cust-1", []domain.OrderItem{{SKU: "KEY-1", Quantity: 1, UnitPriceCents: 100}}, now); !errors.Is(err, domain.ErrInvalidOrder) {
		t.Fatalf("expected ErrInvalidOrder for empty orderID, got %v", err)
	}
	if _, err := domain.NewOrder("ord-1", "cust-1", nil, now); !errors.Is(err, domain.ErrEmptyOrder) {
		t.Fatalf("expected ErrEmptyOrder for empty items, got %v", err)
	}

	order, err := domain.NewOrder("ord-1", "cust-1", []domain.OrderItem{
		{SKU: "KEY-1", Quantity: 2, UnitPriceCents: 4500},
	}, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if order.TotalCents != 9000 || order.Status != domain.StatusDraft {
		t.Fatalf("unexpected initial order state: total=%d status=%s", order.TotalCents, order.Status)
	}

	if err := order.MarkPaid(now); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition skipping Confirm, got %v", err)
	}
	if err := order.Confirm(now); err != nil {
		t.Fatalf("confirm failed: %v", err)
	}
	if err := order.MarkPaid(now); err != nil {
		t.Fatalf("mark paid failed: %v", err)
	}
	if err := order.Cancel(now); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition cancelling paid order, got %v", err)
	}
}

func TestDomainInventoryReserveAndRelease(t *testing.T) {
	item := &domain.InventoryItem{SKU: "KEY-1", Available: 5, Reserved: 0}

	if err := item.Reserve(0); !errors.Is(err, domain.ErrInvalidQuantity) {
		t.Fatalf("expected ErrInvalidQuantity for 0, got %v", err)
	}
	if err := item.Reserve(6); !errors.Is(err, domain.ErrInsufficientStock) {
		t.Fatalf("expected ErrInsufficientStock, got %v", err)
	}
	if err := item.Reserve(3); err != nil {
		t.Fatalf("reserve failed: %v", err)
	}
	if item.Available != 2 || item.Reserved != 3 {
		t.Fatalf("unexpected counts after reserve: avail=%d reserved=%d", item.Available, item.Reserved)
	}

	if err := item.Release(2); err != nil {
		t.Fatalf("release failed: %v", err)
	}
	if item.Available != 4 || item.Reserved != 1 {
		t.Fatalf("unexpected counts after release: avail=%d reserved=%d", item.Available, item.Reserved)
	}
}
