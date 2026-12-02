package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"orderflow/internal/core/domain"
	"orderflow/internal/core/ports"
)

// orderRow is the database persistence model for orderflow.orders, kept separate from domain.Order.
type orderRow struct {
	ID         string
	CustomerID string
	Status     string
	TotalCents int64
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// orderItemRow is the database persistence model for orderflow.order_items.
type orderItemRow struct {
	SKU            string
	Quantity       int
	UnitPriceCents int64
}

func (row orderRow) toDomain(itemRows []orderItemRow) *domain.Order {
	domainItems := make([]domain.OrderItem, 0, len(itemRows))
	for _, itemRow := range itemRows {
		domainItems = append(domainItems, domain.OrderItem{
			SKU:            itemRow.SKU,
			Quantity:       itemRow.Quantity,
			UnitPriceCents: itemRow.UnitPriceCents,
		})
	}

	return &domain.Order{
		ID:         row.ID,
		CustomerID: row.CustomerID,
		Status:     domain.OrderStatus(row.Status),
		Items:      domainItems,
		TotalCents: row.TotalCents,
		CreatedAt:  row.CreatedAt.UTC(),
		UpdatedAt:  row.UpdatedAt.UTC(),
	}
}

// OrderRepository persists and retrieves orders in PostgreSQL.
type OrderRepository struct {
	pool *pgxpool.Pool
}

// NewOrderRepository creates a PostgreSQL-backed OrderRepository.
func NewOrderRepository(pool *pgxpool.Pool) *OrderRepository {
	return &OrderRepository{pool: pool}
}

func (repository *OrderRepository) Save(ctx context.Context, order *domain.Order) error {
	executor, inTransaction := executorFromContext(ctx, repository.pool)
	if inTransaction {
		return repository.saveWithExecutor(ctx, executor, order)
	}

	// When called outside WithinTransaction (e.g. PayOrder), keep order header and items atomic.
	transaction, err := repository.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin save order transaction: %w", err)
	}
	defer func() {
		_ = transaction.Rollback(ctx)
	}()

	if err := repository.saveWithExecutor(ctx, transaction, order); err != nil {
		return err
	}
	return transaction.Commit(ctx)
}

func (repository *OrderRepository) saveWithExecutor(
	ctx context.Context,
	executor queryExecutor,
	order *domain.Order,
) error {
	const upsertOrderSQL = `
		INSERT INTO orderflow.orders (id, customer_id, status, total_cents, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (id) DO UPDATE SET
			customer_id = EXCLUDED.customer_id,
			status      = EXCLUDED.status,
			total_cents = EXCLUDED.total_cents,
			updated_at  = EXCLUDED.updated_at;
	`
	if _, err := executor.Exec(
		ctx,
		upsertOrderSQL,
		order.ID,
		order.CustomerID,
		string(order.Status),
		order.TotalCents,
		order.CreatedAt.UTC(),
		order.UpdatedAt.UTC(),
	); err != nil {
		return fmt.Errorf("upsert order %s: %w", order.ID, err)
	}

	if _, err := executor.Exec(ctx, `DELETE FROM orderflow.order_items WHERE order_id = $1`, order.ID); err != nil {
		return fmt.Errorf("clear items for order %s: %w", order.ID, err)
	}

	const insertItemSQL = `
		INSERT INTO orderflow.order_items (order_id, line_index, sku, quantity, unit_price_cents)
		VALUES ($1, $2, $3, $4, $5);
	`
	for lineIndex, item := range order.Items {
		if _, err := executor.Exec(
			ctx,
			insertItemSQL,
			order.ID,
			lineIndex,
			item.SKU,
			item.Quantity,
			item.UnitPriceCents,
		); err != nil {
			return fmt.Errorf("insert item %s for order %s: %w", item.SKU, order.ID, err)
		}
	}

	return nil
}

func (repository *OrderRepository) FindByID(ctx context.Context, orderID string) (*domain.Order, error) {
	executor, _ := executorFromContext(ctx, repository.pool)

	const selectOrderSQL = `
		SELECT id, customer_id, status, total_cents, created_at, updated_at
		FROM orderflow.orders
		WHERE id = $1;
	`
	var row orderRow
	err := executor.QueryRow(ctx, selectOrderSQL, orderID).Scan(
		&row.ID,
		&row.CustomerID,
		&row.Status,
		&row.TotalCents,
		&row.CreatedAt,
		&row.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ports.ErrOrderNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("query order %s: %w", orderID, err)
	}

	const selectItemsSQL = `
		SELECT sku, quantity, unit_price_cents
		FROM orderflow.order_items
		WHERE order_id = $1
		ORDER BY line_index ASC;
	`
	rows, err := executor.Query(ctx, selectItemsSQL, orderID)
	if err != nil {
		return nil, fmt.Errorf("query order items %s: %w", orderID, err)
	}
	defer rows.Close()

	var itemRows []orderItemRow
	for rows.Next() {
		var itemRow orderItemRow
		if scanErr := rows.Scan(&itemRow.SKU, &itemRow.Quantity, &itemRow.UnitPriceCents); scanErr != nil {
			return nil, fmt.Errorf("scan order item %s: %w", orderID, scanErr)
		}
		itemRows = append(itemRows, itemRow)
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("iterate order items %s: %w", orderID, rows.Err())
	}

	return row.toDomain(itemRows), nil
}
