package memory

import (
	"context"
	"sync"

	"orderflow/internal/core/domain"
	"orderflow/internal/core/ports"
)

// OrderRepository stores orders in memory using defensive copies.
type OrderRepository struct {
	mutex  sync.RWMutex
	orders map[string]domain.Order
}

// NewOrderRepository creates an empty in-memory OrderRepository.
func NewOrderRepository() *OrderRepository {
	return &OrderRepository{
		orders: make(map[string]domain.Order),
	}
}

func (repository *OrderRepository) Save(_ context.Context, order *domain.Order) error {
	repository.mutex.Lock()
	defer repository.mutex.Unlock()

	storedCopy := *order
	storedCopy.Items = append([]domain.OrderItem(nil), order.Items...)
	repository.orders[order.ID] = storedCopy
	return nil
}

func (repository *OrderRepository) FindByID(_ context.Context, orderID string) (*domain.Order, error) {
	repository.mutex.RLock()
	defer repository.mutex.RUnlock()

	storedOrder, exists := repository.orders[orderID]
	if !exists {
		return nil, ports.ErrOrderNotFound
	}

	resultCopy := storedOrder
	resultCopy.Items = append([]domain.OrderItem(nil), storedOrder.Items...)
	return &resultCopy, nil
}
