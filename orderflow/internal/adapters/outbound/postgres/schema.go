package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

const schemaSQL = `
CREATE SCHEMA IF NOT EXISTS orderflow;

CREATE TABLE IF NOT EXISTS orderflow.orders (
	id          TEXT PRIMARY KEY,
	customer_id TEXT NOT NULL,
	status      TEXT NOT NULL,
	total_cents BIGINT NOT NULL CHECK (total_cents >= 0),
	created_at  TIMESTAMPTZ NOT NULL,
	updated_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS orderflow.order_items (
	order_id         TEXT NOT NULL REFERENCES orderflow.orders(id) ON DELETE CASCADE,
	line_index       INT NOT NULL,
	sku              TEXT NOT NULL,
	quantity         INT NOT NULL CHECK (quantity > 0),
	unit_price_cents BIGINT NOT NULL CHECK (unit_price_cents >= 0),
	PRIMARY KEY (order_id, line_index)
);

CREATE TABLE IF NOT EXISTS orderflow.inventory (
	sku       TEXT PRIMARY KEY,
	available INT NOT NULL CHECK (available >= 0),
	reserved  INT NOT NULL CHECK (reserved >= 0)
);
`

// EnsureSchema creates the isolated orderflow schema and tables idempotently.
func EnsureSchema(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, schemaSQL)
	return err
}
