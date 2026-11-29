# Level 5 — Retries, backoff, poison events, and the dead-letter topic

## Goal

Make a consumer failure policy visible: retry failures that may recover, send permanent or exhausted failures to a dead-letter topic (DLT), and preserve enough context for an operator to inspect or replay a failed event.

The worker consumes the source topic and its retry topic in one consumer group. A failed record is first written to the retry or DLT topic; only after Kafka acknowledges that write does the worker commit the input offset. This ordering avoids losing a failed event, but there is still a gap: the process could stop after forwarding and before committing the input. That can create a duplicate retry/DLT record. Level 7 Kafka transactions will study atomic Kafka-to-Kafka handoff.

## What changed

- [`pkg/kafka/failure.go`](../../pkg/kafka/failure.go) defines retryable errors, retry settings, header names, and the operator-readable failure envelope.
- [`pkg/kafka/consumer.go`](../../pkg/kafka/consumer.go) classifies handler failures, schedules retry records with exponential backoff and jitter, consumes retry records after their due time, forwards permanent/exhausted failures to the DLT, and commits input only after a successful output write.
- [`cmd/kafka-worker/main.go`](../../cmd/kafka-worker/main.go) adds retry/DLT configuration and controlled transient/permanent failure simulation.
- [`cmd/kafka-dlt-replay`](../../cmd/kafka-dlt-replay/main.go) republishes a selected number of DLT events to the source topic and commits their DLT offsets after successful publication.

The load command already produces valid event envelopes with unique IDs, so one-record runs can trigger the failure exercises without using the API.

## Function-by-function walkthrough

### `pkg/kafka/failure.go`

- **`RetryableError`** wraps an underlying `Err`. Its `Error()` method exposes the message and `Unwrap()` lets Go's `errors` package inspect the original error.
- **`Retryable(err error) error`** wraps `err` in `RetryableError`. A handler uses it only when trying again later may succeed. Plain errors are treated as permanent when retry routing is enabled.
- **`IsRetryable(err error) bool`** checks the wrapped error chain for `RetryableError`. The consumer uses this result to choose retry topic versus DLT.
- **`RetrySettings`** holds the retry topic, DLT topic, number of retries after the original attempt, and base/maximum delays. The worker derives topic names by adding `.retry` and `.dlt` to the source topic.
- **`FailureEnvelope`** is the JSON value written to the DLT. It stores the original source topic, partition and offset; event ID/type when available; total attempts; last error; failure time; and original key, headers, and value bytes. JSON base64-encodes the byte slices, preserving even a malformed original value. The operator can identify the source record and a replay command can reconstruct it.

### `pkg/kafka/consumer.go`

- **`EventHandler`** is a callback with inputs `(ctx, envelope, record, attempt)` and an `error` result. `ctx` bounds application work, `envelope` is the decoded event, `record` preserves Kafka key/value/headers and location, and `attempt` is zero for the original record and increases on retry-topic deliveries.
- **`NewConsumerWithSettings(settings)`** validates the retry and DLT topic names, retry limits, and delays. If retry routing is enabled, it subscribes to both the source and retry topics in the same group. The DLT is a write destination and is not consumed by this worker.
- **`(consumer *Consumer) Run(ctx)`** polls Kafka and calls `processRecord` for each record. Cancellation during a wait exits without committing that record, allowing it to be delivered again. Fetch or processing errors stop the worker.
- **`(consumer *Consumer) processRecord(ctx, record) error`** decodes the event, waits until a retry record's `retry-after-unix-ms` time, reads its attempt number, and calls the handler. Success commits the input record. A handler error is returned directly if retry routing is disabled; otherwise it is passed to `routeFailure`, and the source/retry input is committed only after forwarding succeeds. An undecodable record cannot be retried safely, so when routing is enabled it is sent directly to the DLT with its original bytes and decoding error.
- **`(consumer *Consumer) commitRecord(ctx, record, envelope) error`** synchronously commits the record with a five-second timeout, logs the commit, and invokes the optional Level 4 after-commit hook. A successful offset commit stores the next offset for that partition.
- **`(consumer *Consumer) routeFailure(ctx, record, envelope, processingErr) error`** reads the current attempt. An explicitly retryable error with attempts remaining is copied to the retry topic with incremented attempt, original-location headers, and a due time. A plain/permanent error or exhausted retry is converted to a `FailureEnvelope` and written to the DLT.
- **`(consumer *Consumer) publishFailure(ctx, record) error`** writes a retry or DLT record synchronously with a ten-second timeout. The input offset is not committed if this write fails.
- **`(consumer *Consumer) publishDeadLetter(ctx, source, envelope, err, attempts) error`** builds the DLT JSON envelope, preserves the original key and value, and writes it to the configured DLT topic.
- **`copyRecord(source, topic)`** copies the key, value, and headers into a new record targeting the requested topic. It avoids mutating the fetched input record.
- **`setHeader(headers, key, value)`** replaces a named header or appends it if absent. Retry routing uses it for attempt and due-time metadata.
- **`recordAttempt(record)`** parses `retry-attempt`; a source record without this header is attempt zero. Invalid or negative values are errors rather than silently resetting the retry count.
- **`waitForRetry(ctx, record)`** parses the due-time header and waits only for the remaining time. If shutdown cancels the wait, it returns without handling or committing the retry record.
- **`retryDelay(settings, attempt)`** doubles the base delay for each retry attempt, applies random jitter between roughly one-half and one-and-a-half times that value, and caps the result at `MaxDelay`.
- **`ensureSourceHeaders(retryRecord, source)`** adds the original topic, partition, and offset on the first retry. Later retry copies keep those original coordinates rather than replacing them with retry-topic coordinates.
- **`headerValue(record, name)`** returns the first matching header's text value or an empty string.
- **`sourceLocation(record)`** uses saved original-location headers for a retry record; otherwise it returns the current record's topic, partition, and offset.

### `cmd/kafka-worker/main.go`

- **`run(args []string) error`** parses the Level 3/4 options plus `-enable-retry-dlt`, `-max-retries`, `-retry-base-delay`, `-retry-max-delay`, `-simulate-failure`, and `-failures-before-success`. When retry routing is enabled, it derives retry/DLT names from the configured source topic and passes the policy to `NewConsumerWithSettings`.
- The injected **handler closure** can simulate a transient error for the first N deliveries, then succeed; or return an ordinary permanent error every time. If `-process-db-effects` is also enabled, successful handling calls the Level 4 idempotent PostgreSQL repository. Thus a failure before the effect does not create a database row; a retried success applies it once.
- **`envOr(name, fallback)`** reads an environment variable used for the worker identity and returns the fallback if it is empty.

### `cmd/kafka-dlt-replay`

- **`main()`** passes command-line arguments to `run`, logs errors, and exits nonzero on failure.
- **`parseOptions(args)`** requires bootstrap address, source topic, DLT topic, and a dedicated replay group ID. `count` limits the number of DLT records to republish; `wait-timeout` bounds waiting for them.
- **`run(args)`** creates a Kafka client that consumes the DLT with auto-commit disabled, then calls `replayRecords`.
- **`replayRecords(client, options)`** polls until it has replayed `count` records or the wait timeout expires. Each record goes through `replayOne`; it reports how many were republished.
- **`replayOne(ctx, client, deadLetter, sourceTopic)`** decodes `FailureEnvelope`, validates the event ID and original value, reconstructs a source-topic record, synchronously publishes it, and only then commits the DLT record's offset. If publish succeeds but DLT commit does not, rerunning can republish a duplicate; the original event ID lets the Level 4 consumer effect remain idempotent.
- **`replayHeaders(headers)`** preserves useful original headers while removing retry attempt, due-time, and source-location metadata. It returns fresh header values so replay does not mutate the decoded envelope.
- **`envOr(name, fallback)`** chooses the bootstrap address from the environment or the local host default.

## Retry policy and limits

`-max-retries 3` means up to three retry-topic deliveries after the first source-topic attempt: at most four handler attempts total. `-retry-base-delay` sets the initial exponential delay; `-retry-max-delay` caps it. Jitter spreads retries from many failing records so they do not all hit a recovering dependency at once.

Only errors wrapped with `kafka.Retryable(err)` are retried. Other errors are treated as permanent and sent directly to the DLT. Once a retryable failure reaches the retry limit, it also goes to the DLT. In this lab the command-line simulation marks transient failures explicitly; real handlers should classify known temporary conditions (for example a brief database outage) and leave invalid input or unsupported event versions permanent.

Retry records retain the original key, value, and headers and carry `retry-attempt`, `retry-after-unix-ms`, and original source location. The retry topic should have the same partition count as the source topic so keyed records keep the same partition number when forwarded. The consumer waits synchronously for the due time; this can hold up other work in that worker and can delay later records on a partition. Forwarding a later record to a retry topic can also let a later event for the same key finish before the earlier event's retry, so this simple retry design does not preserve strict per-key order across failures. A production system may use tiered retry topics or a scheduler to avoid that head-of-line blocking.

Forwarding then committing is **not atomic**. If the retry/DLT write succeeds and the process stops before the input offset commit, the input is replayed and can be forwarded again. That is why the failure envelope carries source coordinates and why downstream business effects still need event-ID idempotency. Kafka transactions can close this Kafka-to-Kafka gap, covered later in Level 7.

## Setup

Use a separate topic and create source, retry, and DLT topics with the same three partitions. The local cluster has one broker, so replication factor is one:

```powershell
docker compose --profile kafka up -d kafka postgres

go run ./cmd/kafka-admin topic-create -name task-events-level5.retry -partitions 3
go run ./cmd/kafka-admin topic-create -name task-events-level5.dlt -partitions 3
```

If these topics already exist, describe them and confirm they have three partitions. To repeat from empty data, stop the lab consumers and delete/recreate only these three disposable topics; deleting a topic removes its records.

In each worker and load-generator terminal, set the source topic. Use the same consumer group, `level5-lab`, for all experiments. Start each worker before producing the next single record, then stop it after the routed record is committed. That way a new group does not replay earlier lab records from the beginning.

```powershell
$env:KAFKA_TASK_EVENTS_TOPIC = "task-events-level5"
```

Run the worker before publishing a record. `kafka-load` generates a unique event ID, so a single-record run makes each failure easy to follow.

## Experiments

### A. Transient failure succeeds after retries

Terminal 1:

```powershell
$env:KAFKA_TASK_EVENTS_TOPIC = "task-events-level5"
go run ./cmd/kafka-worker -group-id level5-lab -instance-id transient-worker -process-db-effects -enable-retry-dlt -simulate-failure transient -failures-before-success 2 -max-retries 3 -retry-base-delay 300ms -retry-max-delay 2s
```

Terminal 2:

```powershell
$env:KAFKA_TASK_EVENTS_TOPIC = "task-events-level5"
go run ./cmd/kafka-load --topic task-events-level5 --count 1 --key-mode same
```

Observe attempt 0 fail and route to `.retry`, attempt 1 fail and route again, then attempt 2 succeed and commit. PostgreSQL should show one event effect for the event ID. Stop the worker with Ctrl+C after the offset commit.

### B. Permanent poison event goes directly to the DLT

Start the same group with permanent failure simulation:

```powershell
$env:KAFKA_TASK_EVENTS_TOPIC = "task-events-level5"
go run ./cmd/kafka-worker -group-id level5-lab -instance-id poison-worker -process-db-effects -enable-retry-dlt -simulate-failure permanent
```

Publish one record from another terminal using the Level 5 topic command above. It should be sent to `.dlt` after one handler attempt, then the source offset should commit. Stop the worker with Ctrl+C and inspect the DLT:

```powershell
docker exec task_manager_kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic task-events-level5.dlt --from-beginning --max-messages 1 --property print.key=true --property print.partition=true --property print.offset=true
```

The JSON value should include event ID/type, original source topic/partition/offset, attempt count, error, failure time, original key/headers, and original JSON value.

### C. Retry limit sends a transient failure to the DLT

Start the same group with more simulated failures than allowed retries:

```powershell
$env:KAFKA_TASK_EVENTS_TOPIC = "task-events-level5"
go run ./cmd/kafka-worker -group-id level5-lab -instance-id exhausted-worker -enable-retry-dlt -simulate-failure transient -failures-before-success 99 -max-retries 2 -retry-base-delay 200ms -retry-max-delay 1s
```

Publish one record. It should receive the original attempt plus two retry attempts, then arrive in the DLT with `attempts: 3`. Compare that with the permanent failure, which arrives directly with one attempt. Stop the worker after it commits the source record.

### D. Replay a corrected DLT event

Start a recovery worker in the same group, with DB effects enabled, retry routing enabled, and no failure simulation:

```powershell
$env:KAFKA_TASK_EVENTS_TOPIC = "task-events-level5"
go run ./cmd/kafka-worker -group-id level5-lab -instance-id recovery-worker -process-db-effects -enable-retry-dlt
```

In another terminal, replay one DLT record using a dedicated DLT replay group:

```powershell
go run ./cmd/kafka-dlt-replay -source-topic task-events-level5 -dlt-topic task-events-level5.dlt -group-id level5-dlt-replay -count 1
```

The recovery worker should process the original value with its original event ID, apply the PostgreSQL effect, and commit the source offset. Replaying the same DLT record again can publish the same event ID; the Level 4 database marker should prevent a second effect. Here, “corrected” means the consumer failure condition has been fixed. The replay command republishes the original bytes and does not edit malformed payloads; a DLT record without a valid event ID is rejected and needs an operator-created corrected event first.

### E. Observe forwarding/commit gap

While a failure is routed, terminate the worker after the log `Kafka event scheduled for retry` or `Kafka event sent to dead-letter topic` but before `Kafka event offset committed`. Restart the same group. The source record can be forwarded a second time because Kafka has no transaction joining the produce and input offset commit in this level. Compare event ID and original source coordinates in the duplicate retry/DLT records. The Level 4 consumer effect remains deduplicated by event ID; Level 7 will introduce a Kafka transaction for this handoff.

## Questions before Level 6

1. Which errors should be marked retryable, and which should go directly to the DLT?
2. Does `max-retries=3` mean three total attempts or three retries after the original? How can the failure envelope show this?
3. Why is a retry record written before its source offset is committed?
4. What duplicate can occur in the produce-then-commit gap? Which metadata helps identify it?
5. Why can waiting for `retry-after` block later work? What could replace blocking waits at larger scale?
6. What does the DLT preserve that a plain error log would not?
7. Why does replay preserve the original event ID, and how does the database make replay safe?

