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

// CreateTaskEventOutboxTable creates the transactional outbox used by the API lab.
func CreateTaskEventOutboxTable(databasePool *sql.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const schema = `
	CREATE TABLE IF NOT EXISTS task_event_outbox (
		id BIGSERIAL PRIMARY KEY,
		event_id TEXT NOT NULL UNIQUE,
		topic TEXT NOT NULL,
		record_key BYTEA NOT NULL,
		record_value BYTEA NOT NULL,
		record_headers JSONB NOT NULL DEFAULT '[]'::jsonb,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		locked_at TIMESTAMPTZ,
		locked_by TEXT,
		attempts INT NOT NULL DEFAULT 0,
		last_error TEXT,
		published_at TIMESTAMPTZ
	);

	CREATE INDEX IF NOT EXISTS task_event_outbox_pending_idx
		ON task_event_outbox (available_at, id)
		WHERE published_at IS NULL;`
	if _, err := databasePool.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("create task event outbox table: %w", err)
	}
	return nil
}
