package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Unexported key prevents collisions and keeps pgx types hidden from internal/core.
type transactionContextKey struct{}

// queryExecutor abstracts *pgxpool.Pool and pgx.Tx so repositories work both inside and outside transactions.
type queryExecutor interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func executorFromContext(ctx context.Context, pool *pgxpool.Pool) (queryExecutor, bool) {
	if activeTx, ok := ctx.Value(transactionContextKey{}).(pgx.Tx); ok && activeTx != nil {
		return activeTx, true
	}
	return pool, false
}

// TransactionManager implements ports.TransactionManager using PostgreSQL ACID transactions.
type TransactionManager struct {
	pool *pgxpool.Pool
}

// NewTransactionManager creates a PostgreSQL-backed TransactionManager.
func NewTransactionManager(pool *pgxpool.Pool) *TransactionManager {
	return &TransactionManager{pool: pool}
}

// WithinTransaction runs operation inside a single pgx.Tx, committing on nil or rolling back on error.
func (manager *TransactionManager) WithinTransaction(
	ctx context.Context,
	operation func(transactionContext context.Context) error,
) error {
	if _, alreadyInTransaction := executorFromContext(ctx, manager.pool); alreadyInTransaction {
		return operation(ctx)
	}

	transaction, err := manager.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin postgres transaction: %w", err)
	}
	defer func() {
		_ = transaction.Rollback(ctx)
	}()

	transactionContext := context.WithValue(ctx, transactionContextKey{}, transaction)
	if err := operation(transactionContext); err != nil {
		return err
	}

	if err := transaction.Commit(ctx); err != nil {
		return fmt.Errorf("commit postgres transaction: %w", err)
	}
	return nil
}
