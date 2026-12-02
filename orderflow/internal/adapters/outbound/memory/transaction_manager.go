package memory

import "context"

// TransactionManager executes operations sequentially in memory without real database ACID rollback.
// Phase 3 replaces this adapter with a PostgreSQL implementation using real database transactions.
type TransactionManager struct{}

// NewTransactionManager creates an in-memory TransactionManager.
func NewTransactionManager() *TransactionManager {
	return &TransactionManager{}
}

func (manager *TransactionManager) WithinTransaction(
	ctx context.Context,
	operation func(transactionContext context.Context) error,
) error {
	return operation(ctx)
}
