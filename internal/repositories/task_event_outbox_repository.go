package repositories

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/internal/events"
	"task-manager/pkg/database"
)

type OutboxMessage struct {
	ID       int64
	EventID  string
	Topic    string
	Key      []byte
	Value    []byte
	Headers  []kgo.RecordHeader
	Attempts int
}

type TaskEventOutboxWriter interface {
	Enqueue(ctx context.Context, topic string, key []byte, event events.Envelope) error
}

type TaskEventOutbox interface {
	TaskEventOutboxWriter
	ClaimBatch(ctx context.Context, workerID string, limit int, lease time.Duration) ([]OutboxMessage, error)
	MarkPublished(ctx context.Context, id int64, workerID string) error
	MarkFailed(ctx context.Context, id int64, workerID string, publishErr error, retryDelay time.Duration) error
	PendingStats(ctx context.Context) (count int64, oldestAge time.Duration, err error)
	DeletePublishedBefore(ctx context.Context, retention time.Duration, limit int) (int64, error)
}

type PostgresTaskEventOutboxRepository struct {
	databasePool *sql.DB
	transactor   database.Transactor
}

func NewPostgresTaskEventOutboxRepository(databasePool *sql.DB, transactor database.Transactor) *PostgresTaskEventOutboxRepository {
	return &PostgresTaskEventOutboxRepository{databasePool: databasePool, transactor: transactor}
}

func (repo *PostgresTaskEventOutboxRepository) Enqueue(ctx context.Context, topic string, key []byte, event events.Envelope) error {
	value, err := events.Marshal(event)
	if err != nil {
		return err
	}
	headers, err := json.Marshal([]kgo.RecordHeader{
		{Key: "content-type", Value: []byte("application/json")},
		{Key: "event-type", Value: []byte(event.EventType)},
		{Key: "schema-version", Value: []byte(fmt.Sprintf("%d", event.SchemaVersion))},
	})
	if err != nil {
		return fmt.Errorf("encode outbox headers: %w", err)
	}
	if topic == "" || event.EventID == "" {
		return errors.New("outbox topic and event ID must not be empty")
	}
	executor := database.GetExecutor(ctx, repo.databasePool)
	_, err = executor.ExecContext(ctx,
		`INSERT INTO task_event_outbox (event_id, topic, record_key, record_value, record_headers)
		 VALUES ($1, $2, $3, $4, $5::jsonb)`,
		event.EventID,
		topic,
		key,
		value,
		string(headers),
	)
	if err != nil {
		return fmt.Errorf("insert task event into outbox: %w", err)
	}
	return nil
}

func (repo *PostgresTaskEventOutboxRepository) ClaimBatch(ctx context.Context, workerID string, limit int, lease time.Duration) ([]OutboxMessage, error) {
	if workerID == "" || limit < 1 || lease <= 0 {
		return nil, errors.New("outbox worker ID, positive batch limit, and positive lease are required")
	}
	var messages []OutboxMessage
	err := repo.transactor.WithinTransaction(ctx, func(transactionContext context.Context) error {
		query := `
		WITH candidates AS (
			SELECT id
			FROM task_event_outbox
			WHERE published_at IS NULL
			  AND available_at <= NOW()
			  AND (locked_at IS NULL OR locked_at < NOW() - ($3 * INTERVAL '1 second'))
			ORDER BY id
			FOR UPDATE SKIP LOCKED
			LIMIT $2
		)
		UPDATE task_event_outbox AS outbox
		SET locked_at = NOW(), locked_by = $1, attempts = attempts + 1
		FROM candidates
		WHERE outbox.id = candidates.id
		RETURNING outbox.id, outbox.event_id, outbox.topic, outbox.record_key,
		          outbox.record_value, outbox.record_headers, outbox.attempts;`
		executor := database.GetExecutor(transactionContext, repo.databasePool)
		rows, err := executor.QueryContext(transactionContext, query, workerID, limit, lease.Seconds())
		if err != nil {
			return fmt.Errorf("claim pending outbox messages: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var message OutboxMessage
			var encodedHeaders []byte
			if err := rows.Scan(&message.ID, &message.EventID, &message.Topic, &message.Key, &message.Value, &encodedHeaders, &message.Attempts); err != nil {
				return fmt.Errorf("scan claimed outbox message: %w", err)
			}
			if err := json.Unmarshal(encodedHeaders, &message.Headers); err != nil {
				return fmt.Errorf("decode headers for outbox event %q: %w", message.EventID, err)
			}
			messages = append(messages, message)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("iterate claimed outbox messages: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return messages, nil
}

func (repo *PostgresTaskEventOutboxRepository) MarkPublished(ctx context.Context, id int64, workerID string) error {
	result, err := repo.databasePool.ExecContext(ctx,
		`UPDATE task_event_outbox
		 SET published_at = NOW(), locked_at = NULL, locked_by = NULL, last_error = NULL
		 WHERE id = $1 AND locked_by = $2 AND published_at IS NULL`, id, workerID)
	if err != nil {
		return fmt.Errorf("mark outbox message %d published: %w", id, err)
	}
	return requireOneOutboxRow(result, id, "mark published")
}

func (repo *PostgresTaskEventOutboxRepository) MarkFailed(ctx context.Context, id int64, workerID string, publishErr error, retryDelay time.Duration) error {
	result, err := repo.databasePool.ExecContext(ctx,
		`UPDATE task_event_outbox
		 SET available_at = NOW() + ($4 * INTERVAL '1 second'), locked_at = NULL, locked_by = NULL, last_error = $3
		 WHERE id = $1 AND locked_by = $2 AND published_at IS NULL`,
		id, workerID, publishErr.Error(), retryDelay.Seconds())
	if err != nil {
		return fmt.Errorf("release failed outbox message %d: %w", id, err)
	}
	return requireOneOutboxRow(result, id, "release failed publish")
}

func (repo *PostgresTaskEventOutboxRepository) PendingStats(ctx context.Context) (int64, time.Duration, error) {
	var count int64
	var oldestAgeSeconds float64
	err := repo.databasePool.QueryRowContext(ctx,
		`SELECT COUNT(*), COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at))), 0)
		 FROM task_event_outbox WHERE published_at IS NULL`).Scan(&count, &oldestAgeSeconds)
	if err != nil {
		return 0, 0, fmt.Errorf("query outbox pending statistics: %w", err)
	}
	return count, time.Duration(oldestAgeSeconds * float64(time.Second)), nil
}

func (repo *PostgresTaskEventOutboxRepository) DeletePublishedBefore(ctx context.Context, retention time.Duration, limit int) (int64, error) {
	if retention <= 0 || limit < 1 {
		return 0, errors.New("outbox retention and cleanup limit must be positive")
	}
	result, err := repo.databasePool.ExecContext(ctx,
		`WITH stale AS (
			SELECT id FROM task_event_outbox
			WHERE published_at IS NOT NULL AND published_at < NOW() - ($1 * INTERVAL '1 second')
			ORDER BY published_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT $2
		)
		DELETE FROM task_event_outbox AS outbox USING stale WHERE outbox.id = stale.id`,
		retention.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("delete retained published outbox rows: %w", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count deleted outbox rows: %w", err)
	}
	return deleted, nil
}

func requireOneOutboxRow(result sql.Result, id int64, operation string) error {
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s outbox message %d: check affected rows: %w", operation, id, err)
	}
	if rowsAffected != 1 {
		return fmt.Errorf("%s outbox message %d: it is not owned by this worker", operation, id)
	}
	return nil
}
