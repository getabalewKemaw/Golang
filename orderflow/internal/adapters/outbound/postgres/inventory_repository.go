package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"orderflow/internal/core/domain"
	"orderflow/internal/core/ports"
)

// inventoryRow is the SQL persistence model for orderflow.inventory.
type inventoryRow struct {
	SKU       string
	Available int
	Reserved  int
}

func (row inventoryRow) toDomain() *domain.InventoryItem {
	return &domain.InventoryItem{
		SKU:       row.SKU,
		Available: row.Available,
		Reserved:  row.Reserved,
	}
}

// InventoryRepository persists and locks inventory stock rows in PostgreSQL.
type InventoryRepository struct {
	pool *pgxpool.Pool
}

// NewInventoryRepository creates a PostgreSQL-backed InventoryRepository.
func NewInventoryRepository(pool *pgxpool.Pool) *InventoryRepository {
	return &InventoryRepository{pool: pool}
}

// Seed initializes or resets stock counts for local demos and integration tests.
func (repository *InventoryRepository) Seed(ctx context.Context, sku string, availableQuantity int) error {
	const seedSQL = `
		INSERT INTO orderflow.inventory (sku, available, reserved)
		VALUES ($1, $2, 0)
		ON CONFLICT (sku) DO UPDATE SET
			available = EXCLUDED.available,
			reserved  = 0;
	`
	_, err := repository.pool.Exec(ctx, seedSQL, sku, availableQuantity)
	return err
}

func (repository *InventoryRepository) FindBySKU(ctx context.Context, sku string) (*domain.InventoryItem, error) {
	executor, inTransaction := executorFromContext(ctx, repository.pool)

	selectSQL := `SELECT sku, available, reserved FROM orderflow.inventory WHERE sku = $1`
	if inTransaction {
		// Lock row inside active transaction to prevent concurrent overselling.
		selectSQL += ` FOR UPDATE`
	}

	var row inventoryRow
	err := executor.QueryRow(ctx, selectSQL, sku).Scan(&row.SKU, &row.Available, &row.Reserved)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ports.ErrInventoryNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("query inventory %s: %w", sku, err)
	}

	return row.toDomain(), nil
}

func (repository *InventoryRepository) Save(ctx context.Context, inventoryItem *domain.InventoryItem) error {
	executor, _ := executorFromContext(ctx, repository.pool)

	const upsertSQL = `
		INSERT INTO orderflow.inventory (sku, available, reserved)
		VALUES ($1, $2, $3)
		ON CONFLICT (sku) DO UPDATE SET
			available = EXCLUDED.available,
			reserved  = EXCLUDED.reserved;
	`
	if _, err := executor.Exec(ctx, upsertSQL, inventoryItem.SKU, inventoryItem.Available, inventoryItem.Reserved); err != nil {
		return fmt.Errorf("save inventory %s: %w", inventoryItem.SKU, err)
	}
	return nil
}
