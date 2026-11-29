# Level 4 — Delivery semantics and idempotent business effects

## Goal

Observe what happens when a consumer's PostgreSQL work and Kafka offset commit cannot be one shared transaction. Make the database effect safe to repeat by using the event ID as a uniqueness key.

The worker now has an optional database-backed lab mode. It writes a processed-event marker and an audit effect to PostgreSQL in one transaction, then commits the Kafka offset. The audit row is the demo business effect: one row records the event that the consumer applied. This mode is opt-in so Level 3's logging-only consumer remains available.

## What changed

- [`pkg/database/kafka_events.go`](../../pkg/database/kafka_events.go) creates `processed_events` and `task_event_effects`.
- [`internal/repositories/processed_event_repository.go`](../../internal/repositories/processed_event_repository.go) inserts the idempotency marker and audit effect in one PostgreSQL transaction. A duplicate `event_id` does not create a second effect.
- [`pkg/kafka/consumer.go`](../../pkg/kafka/consumer.go) accepts an event handler and an after-commit hook. The default order remains handle first, Kafka offset commit second.
- [`cmd/kafka-worker/main.go`](../../cmd/kafka-worker/main.go) adds `-process-db-effects`, `-commit-before-handle`, and controlled `-crash-point` settings.

The marker and effect are separate rows so the atomicity boundary is visible. If the audit insert fails after the marker insert, the PostgreSQL transaction rolls both back. If the database transaction commits but Kafka offset commit does not, replay finds the existing marker and does not insert the effect again.

## Function-by-function walkthrough

### `pkg/database/kafka_events.go`

- **`CreateKafkaEventTables(databasePool *sql.DB) error`** takes the open PostgreSQL pool and creates the two lab tables if missing. Its five-second context bounds the DDL operation. It returns a wrapped SQL error if either table cannot be created. `processed_events.event_id` is the uniqueness constraint; `task_event_effects.event_id` is also its primary key and references the marker.

### `internal/repositories/processed_event_repository.go`

- **`ProcessedEventRepository`** holds the `*sql.DB` pool for fallback execution and a `database.Transactor` for opening transactions. Repository queries use `database.GetExecutor` to select the transaction from the context while inside the callback.
- **`NewProcessedEventRepository(databasePool, transactor)`** stores those dependencies and returns a repository pointer. `databasePool` supplies query access; `transactor` controls atomic commit or rollback.
- **`(repo *ProcessedEventRepository) Apply(ctx, envelope, rawEvent) (applied bool, err error)`** first inserts `envelope.EventID` into `processed_events` with `ON CONFLICT DO NOTHING`. If PostgreSQL reports zero inserted rows, this event ID was already processed, so the method returns `applied=false` without inserting another effect. For a new ID, it inserts `event_type` and the original JSON bytes into `task_event_effects`, then commits both inserts together. `ctx` bounds database work, `envelope` supplies the stable event ID/type, and `rawEvent` is the complete Kafka value stored for inspection. The method returns `true` only if this invocation committed a new effect; any error causes the transactor to roll the transaction back.

The database primary key is the final guard when two copies of the same event are processed concurrently. Both consumers cannot successfully create two marker rows for the same ID.


### `pkg/kafka/consumer.go`

- **`EventHandler`** now has inputs `(context.Context, events.Envelope, *kgo.Record, int)` and an `error` result. Level 4 uses the decoded contract, the full record (including the original value), and attempt number zero. Level 5 uses the attempt number for retries.
- **`ConsumerSettings.HandleEvent`** optionally supplies that handler. When it is nil, the consumer keeps the Level 3 logging-only behavior.
- **`ConsumerSettings.AfterCommit`** optionally supplies a callback invoked only after Kafka confirms the offset commit. The lab uses it to inject a failure at that boundary.
- **`ConsumerSettings.CommitBeforeHandle`** selects an intentionally unsafe mode. When true, the consumer commits the record before invoking its handler. This models at-most-once processing: a failure after the commit can permanently skip the database effect.
- **`(consumer *Consumer) Run(ctx)`** decodes each record, optionally commits first in unsafe mode, invokes the configured handler, and otherwise commits after handling. The commit helper uses a five-second context and logs the record's topic, partition, and offset. Handler or commit errors stop the worker. In the safe default order, the DB effect can be repeated after a crash; in the unsafe order, the offset can advance while the effect is missing.

### `cmd/kafka-worker/main.go`

- **`run(args []string) error`** parses the group/instance/delay settings from Level 3 plus three Level 4 flags. `-process-db-effects` connects to PostgreSQL, creates the lab tables, constructs the repository, and injects a handler into the consumer. `-commit-before-handle` selects the unsafe offset-first ordering. `-crash-point` chooses one controlled failure boundary. Without `-process-db-effects`, PostgreSQL is not opened and the worker stays logging-only.
- The injected **handler closure** receives a decoded envelope, full Kafka record, and attempt number. Level 4 uses the record's value as the bytes to persist and sees attempt zero. With `-crash-point before-effect`, it returns before calling PostgreSQL. Otherwise it calls `Apply`, logs whether the effect was new or a duplicate, and with `after-effect` returns an error after the PostgreSQL transaction has committed but before Kafka offset commit.
- The injected **after-commit closure** returns an error for `-crash-point after-offset-commit`. It runs after Kafka has confirmed the offset, so restarting the same group should not deliver that record again.
- **`-commit-before-handle`** moves the Kafka commit before the DB handler. Combine it with `-crash-point before-effect` to demonstrate how the offset can advance while the business effect is absent. This is intentionally unsafe and only for the lab.

## Delivery outcomes in this exercise

| Order | Failure window | Expected outcome |
| --- | --- | --- |
| Commit offset before DB effect | Worker fails after offset commit, before effect | Event is skipped by this group; effect is missing. This is at-most-once behavior. |
| DB transaction, then offset commit | Worker fails before DB transaction | No effect and no committed progress; event is replayed. |
| DB transaction, then offset commit | DB commits, worker fails before offset commit | Event is replayed, but its ID marker prevents a second effect. This is at-least-once delivery with an effectively-once database effect. |
| DB transaction, then offset commit | Offset commits, then worker fails | Effect exists and group progress moved; restart does not replay that record. |

The last two rows do not create a distributed transaction. They make this specific PostgreSQL effect safe under replay. An HTTP call, email, payment, or write to another database would need its own idempotency or coordination strategy.

## Setup

Start Kafka and PostgreSQL. Create a dedicated topic with three partitions. Leave it empty initially; the failure experiments start the worker before producing each test event so each boundary is easy to identify.

```powershell
docker compose --profile kafka up -d kafka postgres
go run ./cmd/kafka-admin topic-create -name task-events-level4 -partitions 3
```

In every PowerShell terminal used for the worker or load command, set the topic variable:

```powershell
$env:KAFKA_TASK_EVENTS_TOPIC = "task-events-level4"
```

The load command's `event_id` is unique per record and its JSON envelope is accepted by the worker. The worker uses the PostgreSQL settings already loaded from `.env`; its first `-process-db-effects` run creates the lab tables. Keep the same group ID (`level4-demo`) throughout the scenarios below. Each time, start the worker first, publish one record from another terminal, then recover or restart that same group as directed. This avoids a new group replaying older records from the lab topic.

## Failure experiments

The worker reports an injected failure as an error and exits; this is a controlled boundary failure with the same relevant persisted Kafka/PostgreSQL state as a crash at that point. For every scenario, use a new single record and the same group ID so earlier experiments are already committed progress.

### A. Fail before the database effect

In terminal 1, start the worker and inject failure before PostgreSQL work:

```powershell
$env:KAFKA_TASK_EVENTS_TOPIC = "task-events-level4"
go run ./cmd/kafka-worker -group-id level4-demo -instance-id before-worker -process-db-effects -crash-point before-effect
```

In terminal 2, publish one record:

```powershell
go run ./cmd/kafka-load --topic task-events-level4 --count 1 --key-mode same
```

The worker should exit without a processed-event row or effect row and without committing the record. Restart the same group without `-crash-point`:

```powershell
go run ./cmd/kafka-worker -group-id level4-demo -instance-id before-recovery -process-db-effects
```

It should receive and apply the event, then commit its offset. Stop it with Ctrl+C after the commit before beginning the next scenario.

### B. Fail after PostgreSQL commit but before Kafka offset commit

Start the worker with the after-effect failure, then publish one new record from another terminal:

```powershell
go run ./cmd/kafka-worker -group-id level4-demo -instance-id after-db-worker -process-db-effects -crash-point after-effect
```

```powershell
go run ./cmd/kafka-load --topic task-events-level4 --count 1 --key-mode same
```

The log should say `applied=true`, followed by the injected error. Restart the same group without the crash flag:

```powershell
go run ./cmd/kafka-worker -group-id level4-demo -instance-id after-db-recovery -process-db-effects
```

Kafka should replay the event because the offset did not advance; this time the repository should report `applied=false`, then the worker should commit. Query PostgreSQL and verify one marker and one effect for that event ID. Stop the worker with Ctrl+C before scenario C.

### C. Fail after offset commit

Start the worker with the after-commit failure, then publish one new record:

```powershell
go run ./cmd/kafka-worker -group-id level4-demo -instance-id after-offset-worker -process-db-effects -crash-point after-offset-commit
```

```powershell
go run ./cmd/kafka-load --topic task-events-level4 --count 1 --key-mode same
```

The log should show the DB effect and the Kafka offset commit before the injected error. Restart the same group without the crash flag:

```powershell
go run ./cmd/kafka-worker -group-id level4-demo -instance-id after-offset-recovery -process-db-effects
```

That record should not be replayed because its offset was committed. Stop the idle worker before beginning the final scenario.

### D. Compare at-most-once ordering

Start the unsafe worker, then publish one new record:

```powershell
go run ./cmd/kafka-worker -group-id level4-demo -instance-id unsafe-worker -process-db-effects -commit-before-handle -crash-point before-effect
```

```powershell
go run ./cmd/kafka-load --topic task-events-level4 --count 1 --key-mode same
```

The offset commits first, then the injected pre-effect failure exits the worker. Restart the same group without crash flags:

```powershell
go run ./cmd/kafka-worker -group-id level4-demo -instance-id unsafe-recovery -process-db-effects
```

The record should not replay, and the database should have no marker/effect for this event. This demonstrates why committing before business work can lose effects.

### Inspect the database effect

Connect to the local database and inspect recent rows:

```powershell
docker compose exec postgres psql -U postgres -d golang -c "SELECT event_id, processed_at FROM processed_events ORDER BY processed_at DESC LIMIT 10;"
docker compose exec postgres psql -U postgres -d golang -c "SELECT event_id, event_type, applied_at FROM task_event_effects ORDER BY applied_at DESC LIMIT 10;"
```

If your `.env` uses a different database or user, substitute those values. To prove the duplicate case, find the same `event_id` in the worker logs and confirm there is exactly one row in each table.

## Questions before Level 5

1. Why can PostgreSQL and Kafka not commit atomically in this design?
2. Why does the marker and effect need to share one PostgreSQL transaction?
3. In which order does the safe worker perform its database work and Kafka commit? What happens if it fails between them?
4. What makes the effect effectively-once for this PostgreSQL table? What is outside that guarantee?
5. Why does `-commit-before-handle` produce a missing effect after the injected failure?
6. What happens when the same event ID is delivered to two consumers at nearly the same time?
7. How would the design change if the side effect were an email or an external HTTP request?

