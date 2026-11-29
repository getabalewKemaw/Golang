package repositories

import (
	"context"
	"database/sql"
	"fmt"

	"task-manager/internal/events"
	"task-manager/pkg/database"
)

// ProcessedEventRepository stores the idempotency marker and demo business
// effect for one consumed Kafka event.
type ProcessedEventRepository struct {
	databasePool *sql.DB
	transactor   database.Transactor
}

func NewProcessedEventRepository(databasePool *sql.DB, transactor database.Transactor) *ProcessedEventRepository {
	return &ProcessedEventRepository{databasePool: databasePool, transactor: transactor}
}

// Apply records a unique processed-event marker and its audit effect atomically.
// It returns true when this call applied the effect and false for a duplicate.
func (repo *ProcessedEventRepository) Apply(ctx context.Context, envelope events.Envelope, rawEvent []byte) (applied bool, err error) {
	err = repo.transactor.WithinTransaction(ctx, func(transactionContext context.Context) error {
		executor := database.GetExecutor(transactionContext, repo.databasePool)
		result, insertErr := executor.ExecContext(
			transactionContext,
			`INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT (event_id) DO NOTHING`,
			envelope.EventID,
		)
		if insertErr != nil {
			return fmt.Errorf("insert processed event marker: %w", insertErr)
		}
		rowsAffected, rowsErr := result.RowsAffected()
		if rowsErr != nil {
			return fmt.Errorf("check processed event marker result: %w", rowsErr)
		}
		if rowsAffected == 0 {
			return nil
		}

		_, effectErr := executor.ExecContext(
			transactionContext,
			`INSERT INTO task_event_effects (event_id, event_type, payload) VALUES ($1, $2, $3::jsonb)`,
			envelope.EventID,
			envelope.EventType,
			string(rawEvent),
		)
		if effectErr != nil {
			return fmt.Errorf("insert task event effect: %w", effectErr)
		}
		applied = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return applied, nil
}
