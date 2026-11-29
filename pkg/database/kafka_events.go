package database

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// CreateKafkaEventTables creates the tables used by the consumer idempotency lab.
func CreateKafkaEventTables(databasePool *sql.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const schema = `
	CREATE TABLE IF NOT EXISTS processed_events (
		event_id TEXT PRIMARY KEY,
		processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);

	CREATE TABLE IF NOT EXISTS task_event_effects (
		event_id TEXT PRIMARY KEY REFERENCES processed_events(event_id) ON DELETE CASCADE,
		event_type TEXT NOT NULL,
		payload JSONB NOT NULL,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);`
	if _, err := databasePool.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("create Kafka event processing tables: %w", err)
	}
	return nil
}
