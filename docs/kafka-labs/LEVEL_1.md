# Level 1 — First task event, producer, consumer, and record format

## What we added

- `internal/events` defines a versioned JSON event envelope. A `task.created` event contains a random `event_id`, event type, UTC occurrence time, schema version, and a task payload.
- `pkg/kafka` wraps franz-go for publishing and consuming. The producer puts the task ID in the Kafka key and adds content-type, event-type, and schema-version headers.

- The API publishes a `task.created` event after PostgreSQL creates the task. It still sends the old in-memory notification too, so you can compare the local Go channel log with the Kafka consumer output.
- `cmd/kafka-worker` is a separate process and consumer group. It logs the Kafka topic, partition, offset, key, and decoded event.
- Kafka addresses, topic, and consumer group are configurable with `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TASK_EVENTS_TOPIC`, and `KAFKA_TASK_EVENTS_GROUP_ID`.

The API does not wait for Kafka during startup. If the broker is unavailable during a task create, PostgreSQL still commits the task and the API returns success, while the Kafka publish failure is logged. This is an intentional first exercise in the database/Kafka dual-write problem; it can lose an event and will be addressed with the outbox later.


## Start the learning stack

The host Go processes use `localhost:9094`; the API container uses `kafka:9092`. Start Kafka with its profile and the database services. From the repository root:

```powershell
docker compose --profile kafka up -d kafka postgres redis
docker compose ps
```

Create the topic from the Go admin command (three partitions, replication factor one):

```powershell
go run ./cmd/kafka-admin topic-create -name task-events -partitions 3

```

## Run the consumer and API as separate processes

Open one PowerShell terminal for the Kafka consumer:

```powershell
go run ./cmd/kafka-worker
```

Open a second terminal for the API:

```powershell
go run ./cmd/app
```

The API needs the same local Postgres and Redis credentials already used by this repo. Its host configuration should point at the published local ports. The host consumer and API both use `localhost:9094` from `.env` or the default.

Create a task through the existing authenticated API (get a bearer token by registering/logging in via the existing auth endpoints or Swagger):

```powershell
$headers = @{ Authorization = "Bearer <access-token>" }
$body = @{ title = "Learn Kafka record fields"; description = "Publish and inspect one event" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/v1/tasks -Headers $headers -ContentType "application/json" -Body $body
```

Observe both processes:

- API logs the event ID and successful publish (or reports a publish failure).
- The old in-memory pool logs its simulated local event.
- Kafka worker logs `task.created`, the task ID as key, partition and offset, event ID, schema version, and payload.

Stop the consumer with `Ctrl+C`. Stop only the Kafka service with `docker compose stop kafka`.

## Record and routing concepts

```text
Kafka record
  topic:     task-events
  key:       task ID encoded as UTF-8 text (for example "42")
  value:     JSON event envelope
  headers:   content-type, event-type, schema-version
  partition: selected by Kafka's partitioner from the key
  offset:    monotonically increasing position within that partition
```

The key currently makes records for one task route to the same partition under the default partitioner. This is the basis for per-task ordering experiments in Level 2. An offset is local to one partition, so there is no single topic-wide offset sequence.

The Go client starts with a bootstrap address, requests metadata, and then connects to the broker address advertised for the partition leader. That is why host processes and containers need different advertised listeners even though they reach the same broker.

## Failure observation

With Kafka running, create a task and confirm an event arrives. Then stop Kafka and create another task. The task should still be saved, the API should return the created task, and its logs should show the Kafka error. Start Kafka again: the missing event will not appear later because this first version has no outbox. This illustrates the dual-write gap directly.

Do not repeatedly create tasks just to test producer failure against shared data; every request writes a real task row. If you want a clean database, use the repo's existing local database reset process.

## Offset behavior in this first consumer

The consumer uses the group ID `task-event-printer` and the client library's default periodic auto-commit behavior. The configured reset position (`earliest`) applies when the group has no committed position; after a position exists, the group resumes from its committed position. A crash can therefore replay or skip work depending on timing. This worker only prints events, so there is no business side effect to duplicate yet. Level 3 will inspect group assignment and replace auto-commit with explicit commit-after-processing behavior.

## What to explain before Level 2

- Which bytes are the key, which bytes are the value, and what metadata is in headers?
- Why do we use task ID as key? What ordering does the key provide, and what ordering does it not provide?
- What does partition plus offset identify?
- Why does host code use `localhost:9094` while a container uses `kafka:9092`?
- Why can the task exist in PostgreSQL without a corresponding Kafka event?
- When does `earliest` matter for the consumer group, and what determines where it resumes later?
