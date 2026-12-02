package memory

import (
	"context"
	"sync"

	"orderflow/internal/core/domain"
	"orderflow/internal/core/ports"
)

// InventoryRepository stores product stock levels in memory.
type InventoryRepository struct {
	mutex sync.RWMutex
	items map[string]domain.InventoryItem
}

// NewInventoryRepository creates an empty in-memory InventoryRepository.
func NewInventoryRepository() *InventoryRepository {
	return &InventoryRepository{
		items: make(map[string]domain.InventoryItem),
	}
}

// Seed sets initial available stock for local demos or tests.
func (repository *InventoryRepository) Seed(sku string, availableQuantity int) {
	repository.mutex.Lock()
	defer repository.mutex.Unlock()

	repository.items[sku] = domain.InventoryItem{
		SKU:       sku,
		Available: availableQuantity,
		Reserved:  0,
	}
}

func (repository *InventoryRepository) FindBySKU(_ context.Context, sku string) (*domain.InventoryItem, error) {
	repository.mutex.RLock()
	defer repository.mutex.RUnlock()

	storedItem, exists := repository.items[sku]
	if !exists {
		return nil, ports.ErrInventoryNotFound
	}
	itemCopy := storedItem
	return &itemCopy, nil
}

func (repository *InventoryRepository) Save(_ context.Context, inventoryItem *domain.InventoryItem) error {
	repository.mutex.Lock()
	defer repository.mutex.Unlock()

	repository.items[inventoryItem.SKU] = *inventoryItem
	return nil
}
