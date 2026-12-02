package domain

// InventoryItem tracks available and reserved stock for a single SKU.
type InventoryItem struct {
	SKU       string
	Available int
	Reserved  int
}

// Reserve moves units from available to reserved when placing an order.
func (inventory *InventoryItem) Reserve(quantity int) error {
	if quantity <= 0 {
		return ErrInvalidQuantity
	}
	if quantity > inventory.Available {
		return ErrInsufficientStock
	}
	inventory.Available -= quantity
	inventory.Reserved += quantity
	return nil
}

// Release returns reserved stock back to available inventory (e.g. on cancellation).
func (inventory *InventoryItem) Release(quantity int) error {
	if quantity <= 0 || quantity > inventory.Reserved {
		return ErrInvalidQuantity
	}
	inventory.Reserved -= quantity
	inventory.Available += quantity
	return nil
}
