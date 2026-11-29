# Level 2 — Producer delivery, partitioning, ordering, and batching

## Goal

Change one producer setting at a time, observe what Kafka and the client do, and explain the guarantee and the limit. This lab uses a separate `task-events-load` topic so generated measurements do not mix with real `task.created` events.


## What this level adds

- `ProducerSettings` in [`pkg/kafka/producer.go`](../../pkg/kafka/producer.go) exposes acknowledgments, idempotence, retry limit, linger, per-partition batch byte limit, delivery timeout, and compression.
- `NewProducer` keeps the API's normal producer on the reliable defaults. `NewProducerWithSettings` is used by the learning load command so experiments don't silently change API behavior.
- `cmd/kafka-load` uses asynchronous produce calls and a batch hook. It prints successful/failed records, records per second, partition counts, average records per batch, and compressed versus uncompressed bytes.
- Each load record has a unique `event_id`, type `kafka.load_probe`, a sequence number, and repeatable padding. It is synthetic lab data, not a task event.

### How the load command code is divided

The files are in one Go `main` package because they make up one executable, but each file now has one job:

| File | Read it to understand |
| --- | --- |
| [`main.go`](../../cmd/kafka-load/main.go) | The high-level flow: parse settings, construct a producer, send the burst, then report results. |
| [`options.go`](../../cmd/kafka-load/options.go) | CLI flags, defaults, validation, and conversion to `kafka.ProducerSettings`. |
| [`load.go`](../../cmd/kafka-load/load.go) | The synthetic event shape, key modes, async send loop, and final flush. |
| [`metrics.go`](../../cmd/kafka-load/metrics.go) | Thread-safe callbacks for send results and the franz-go batch hook. |
| [`report.go`](../../cmd/kafka-load/report.go) | Turning the collected values into readable JSON with throughput, partition, batch, and compression summaries. |
| [`producer.go`](../../pkg/kafka/producer.go) | The reusable Kafka producer adapter and mapping from settings to franz-go options. |

### Function-by-function code walkthrough

The call path is:

```text
main
  -> run
      -> parseOptions
      -> NewProducerWithSettings
      -> publishLoad
          -> newLoadRecord
              -> loadKey
          -> ProduceAsync callback
              -> recordCompleted
      -> Flush (inside publishLoad)
      -> snapshot metrics
      -> printSummary
```

#### `cmd/kafka-load/main.go`

- **`main()`** has no parameters and no return value. It reads the command-line arguments from `os.Args`, calls `run`, prints a returned error to stderr, and exits with status 1 if the command failed. It keeps process startup and exit behavior out of the producer logic.
- **`run(args []string) error`** receives the command-line words after the program name. It parses them, creates the metrics collectors and Kafka producer, calls `publishLoad`, snapshots the results, and prints the report. It returns an error for invalid options, producer setup failures, flush failures, or record failures. The producer is closed with `defer` on every return path.

#### `cmd/kafka-load/options.go`

- **`runOptions`** is a struct that holds the chosen values for one run: broker address, topic, count, payload size, key mode, acknowledgment mode, idempotence, retries, linger, batch size, delivery timeout, compression, and flush timeout. Passing one struct keeps related settings together instead of giving every helper a long list of separate arguments.
- **`parseOptions(args []string) (runOptions, error)`** registers each command-line flag and its default, parses `args`, and checks local constraints such as positive record count, valid batch size, and supported key mode. It does not connect to Kafka. It returns a populated `runOptions` or an error before any records are sent.
- **`(options runOptions) producerSettings() kafka.ProducerSettings`** converts the command's settings struct into the producer package's settings struct. The receiver `options` is the input; the returned value is passed to `NewProducerWithSettings`.
- **`envOr(name, fallback string) string`** reads an environment variable such as `KAFKA_BOOTSTRAP_SERVERS`. It returns `fallback` when the variable is unset or empty. This supplies the default broker address without requiring a flag every time.

#### `cmd/kafka-load/load.go`

- **`loadEvent`** is the JSON envelope written into the Kafka record value: event ID, event type, occurrence time, schema version, and payload.
- **`loadPayload`** holds the sequence number and padding string. Padding makes records larger and repetitive so the compression comparison has something to measure.
- **`publishLoad(producer, options, results) error`** takes the configured Kafka producer, parsed run settings, and a result collector. It builds and queues `options.count` records asynchronously, then calls `Flush` with the configured timeout and waits for all producer callbacks. It returns a record-construction or flush error. Asynchronous sending gives records a chance to form batches before the final flush.
- **`newLoadRecord(keyMode, sequence, padding) (*kgo.Record, error)`** builds one complete record. `keyMode` decides the Kafka key, `sequence` identifies this generated record in its JSON payload, and `padding` makes the value larger. It returns a Kafka record with key, JSON value, and headers, or an error if the key or JSON cannot be built.
- **`loadKey(mode, sequence) ([]byte, error)`** translates a key mode into key bytes. `none` returns a nil key; `same` returns the constant key `task-42`; `tasks` returns keys cycling from `task-00` through `task-99`. It returns an error for an unsupported mode. The producer's partitioner uses these bytes to choose a partition.

#### `cmd/kafka-load/metrics.go`

- **`newResultMetrics() *resultMetrics`** creates a result collector with an empty partition-count map. Producer callbacks can update it concurrently, so the struct includes a mutex.
- **`(metrics *resultMetrics) recordCompleted(record, err)`** is called once for each producer callback. It increments the failure count and saves the first error when `err` is non-nil. On success, it increments the success count and the count for `record.Partition`.
- **`(metrics *resultMetrics) snapshot() resultSnapshot`** locks the collector and returns a copy of the counters and partition map. Copying lets report generation read a stable result without holding the mutex while callbacks are finishing.
- **`newBatchMetrics() *batchMetrics`** creates an empty batch collector and compression-codec map.
- **`(metrics *batchMetrics) OnProduceBatchWritten(broker, topic, partition, batch)`** implements franz-go's producer-batch hook. The library calls it after a batch is successfully written. It accumulates batch count, number of records, byte counts before/after compression, and codec counts. The first three parameters identify where the batch went; this lab doesn't need them, so they are named `_` and ignored.
- **`(metrics *batchMetrics) snapshot() batchSnapshot`** returns a locked copy of those batch totals for the report.
- **`resultSnapshot` and `batchSnapshot`** are plain copies of the collected numbers. They contain no mutex and are safe to pass to report code after sending has finished.

#### `cmd/kafka-load/report.go`

- **`printSummary(options, elapsed, results, batches) error`** combines the settings and metric snapshots into a JSON object and prints it. `elapsed` is the measured run duration; `results` holds success/failure and partition counts; `batches` holds batch and compression totals. It returns an error only if encoding the summary fails.
- **`sortedPartitionCounts(counts)`** copies the partition counts into a new map after visiting partition IDs in numeric order. This makes the code's iteration deterministic while keeping the original snapshot untouched. JSON object key order itself is not a semantic guarantee.
- **`recordsPerSecond(succeeded, elapsed) float64`** divides successful records by elapsed seconds. It is a throughput measurement for this run, not a production capacity guarantee.
- **`averageBatchSize(batches) float64`** divides the number of records reported in successful batches by the number of batches. It returns zero if no successful batch was observed.
- **`compressionRatio(batches) float64`** divides compressed bytes by uncompressed bytes. A result below 1 means fewer bytes after compression; it returns zero if there are no uncompressed bytes to compare.

#### `pkg/kafka/producer.go`

- **`ProducerSettings`** carries the Kafka options independently of the CLI. `Acks`, `Idempotent`, `Retries`, `Linger`, `BatchBytes`, `Compression`, and `DeliveryTTL` correspond to the producer experiments.
- **`DefaultProducerSettings() ProducerSettings`** returns the settings used by the API when it calls `NewProducer`: `acks=all`, idempotence on, default retry behavior, 10 ms linger, the default batch byte limit, and Snappy compression.
- **`NewProducer(bootstrapServers, topic) (*Producer, error)`** is the simple constructor used by the API. It selects `DefaultProducerSettings` and delegates to the configurable constructor.
- **`NewProducerWithSettings(bootstrapServers, topic, settings, hooks...) (*Producer, error)`** validates broker/topic names and producer settings, maps the selected options to franz-go, attaches optional hooks, and creates the client. `hooks` is how `kafka-load` attaches `batchMetrics`; the API doesn't need to pass a hook. It returns a ready client wrapper or an error if configuration is invalid.
- **`producerCompression(name) (kgo.CompressionCodec, error)`** translates a readable name (`none`, `snappy`, `gzip`, `lz4`, or `zstd`) into franz-go's codec value. Keeping this mapping in one function avoids mixing string parsing into client construction.
- **`(producer *Producer) ProduceAsync(ctx, record, promise)`** queues a record and returns without waiting for Kafka's response. `ctx` controls the record's lifetime, `record` contains key/value/headers, and `promise` is the callback that receives the final record and error. The load command uses this method to queue a burst; the API uses `PublishTaskCreated` instead.
- **`(producer *Producer) Flush(ctx) error`** waits for queued asynchronous records to finish or for `ctx` to expire. It returns a timeout/error if the flush did not complete in time.
- **`(producer *Producer) PublishTaskCreated(ctx, envelope, taskID) error`** is the API path, not the load command path. It serializes one task event, uses the task ID as the record key, and calls `ProduceSync` to wait for the producer result. `ctx` bounds the operation, `envelope` is the event value, and `taskID` supplies the partitioning key.
- **`(producer *Producer) Close()`** releases the underlying franz-go client. The internal `sync.Once` makes shutdown safe if a timeout path closes early and the caller later reaches its deferred close.

The defaults used by the command are `acks=all`, idempotence enabled, the franz-go unlimited retry default (`--retries=-1`), 10 ms linger, a 1,000,012-byte batch limit, and Snappy compression with no-compression fallback when compression does not reduce a batch. The client library documents these producer options and the fact that its idempotence mode requires `acks=all`: [franz-go kgo package](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo@v1.22.3).

## Setup

Start Kafka and create a dedicated three-partition lab topic:

```powershell
docker compose --profile kafka up -d kafka
go run ./cmd/kafka-admin topic-create -name task-events-load -partitions 3
go run ./cmd/kafka-admin topic-describe -name task-events-load
```

If the topic already exists, `topic-create` reports that; continue to `topic-describe`. All experiments should use the same topic partition count unless partitioning itself is what you are studying.

## What the producer options mean

### Acknowledgments (`acks`)

An acknowledgment is the broker response policy for a produce request:

| Mode | What Kafka waits for | What the producer can infer |
| --- | --- | --- |
| `0` | No produce response. | The client wrote bytes to its connection; it cannot confirm the broker stored them. |
| `1` | The current partition leader. | The leader reported the write; a later leader failure can still lose it if a follower had not copied it. |
| `all` | Every replica currently in the In-Sync Replica (ISR) set. | The current ISR reported the write. Durability still depends on ISR size, `min.insync.replicas`, and failure assumptions. |

Important for this lab: the local cluster has one broker and replication factor one. Its ISR contains only that broker, so `acks=all` here is effectively one broker acknowledgment. This setup cannot demonstrate replicated durability. The multi-broker exercise is later.

The load command requires `--idempotent=false` for `acks=0` or `acks=1`. The client correctly rejects idempotent production with those modes because Kafka's idempotent producer requires `acks=all`.

### Retries


The client retries retryable produce failures. A finite `--retries` value caps eligible retries; `-1` leaves franz-go's default, which is effectively unbounded. Retrying improves the chance of recovering from temporary failures, but costs time and does not guarantee that an external database write and a Kafka write happen atomically.

With idempotence disabled, if Kafka stored a batch but its acknowledgment was lost, the client cannot know whether the write happened. Retrying can append it again. With idempotence enabled, Kafka tracks producer identity and sequence numbers to deduplicate the client's protocol retries for that producer session. This is not deduplication of application-level resends: submitting the same logical request again creates another record unless the application has its own idempotency key.

### Idempotent producer

Idempotence is enabled by default for the API's producer. In the lab it is controlled by `--idempotent=true|false`. Kafka can recognize a retry of a producer batch using its producer identity and sequence numbers. That protects the producer's retry path; it does not create a transaction with PostgreSQL, deduplicate a second HTTP `POST`, or make an external side effect exactly once.

When testing `acks=0` or `acks=1`, explicitly disable idempotence. When testing the idempotence comparison, use `acks=all` and hold all other settings constant.

### Partitioning and ordering

The load command offers three key modes:

- `--key-mode tasks`: cycles through 100 keys (`task-00` to `task-99`), showing how a group of keys distributes across partitions.
- `--key-mode same`: gives every record the key `task-42`. This deliberately creates one hot key and sends that key's records to one partition.
- `--key-mode none`: sends records without a key; the client distributes them using its no-key partitioning strategy.

Kafka preserves append order within one partition. It does not provide a total order across all partitions. A key gives a stable routing/ordering lane for that key while the partition count and partitioner stay the same. Adding partitions later can change the key-to-partition mapping, so it is not a promise of one permanent partition assignment over the topic's lifetime.

### Batching and linger

Kafka batches records by topic partition. A larger batch amortizes per-request work, but records may wait longer before a request is sent. `--linger` controls how long a partition's buffer can wait for more records before it is flushed. Linger is a maximum waiting opportunity, not a requirement to wait the full duration if a batch is already ready or a buffer limit is reached.

The normal API uses synchronous `ProduceSync` per task request, which is simple but gives a small single-request workload fewer chances to batch. `cmd/kafka-load` queues records asynchronously and flushes after the burst, so it gives the client a chance to build batches. The batch hook reports what actually happened; don't infer batching just from the configured linger.

`--batch-bytes` caps the uncompressed record batch size for each topic partition. A batch is for one topic-partition; a produce request may carry batches for several partitions. The cap affects when a batch must be cut, but it does not promise that every batch reaches that size. Large records, low traffic, and linger expiry can all send smaller batches. The broker/topic's maximum message size also applies.

### Compression

`--compression` selects `none`, `snappy`, `gzip`, `lz4`, or `zstd`. Kafka compresses record batches, not each record separately. Compression can reduce bytes sent and stored, especially for repeated data, while using CPU. Small or incompressible batches may not get smaller; franz-go can send them uncompressed. The command reports the requested codec and the codecs/byte counts observed on successful batches.

## Run the experiments

Repeat comparisons with the same topic, count, payload size, key mode, and other settings. The first run includes startup/metadata work, so run each variant more than once and compare later runs. Record the results in the table below rather than relying on one noisy timing.


### A. Baseline

```powershell
go run ./cmd/kafka-load --count 5000 --payload-bytes 512 --key-mode tasks --acks all --idempotent=true --retries -1 --linger 10ms --compression snappy
```

The output is JSON. Read `partition_counts`, `batch_count`, `average_records_per_batch`, `records_per_second`, and the compressed/uncompressed byte counts. The producer callback's partition is the actual partition Kafka used.

Example from one 500-record run on this local one-broker cluster: all 500 records succeeded, the keyed workload landed across partitions 0/1/2, and the hook observed three batches averaging about 167 records each. Snappy produced about 33 KB from about 195 KB of uncompressed record data. These measurements vary by timing and machine; they demonstrate how to read the fields, not a performance target.

### B. Key distribution and hot partitions

Run the same load three ways:

```powershell
go run ./cmd/kafka-load --count 3000 --key-mode tasks
go run ./cmd/kafka-load --count 3000 --key-mode same
go run ./cmd/kafka-load --count 3000 --key-mode none
```

The key-mode examples keep the same synthetic payload and default settings. Compare partition counts. Explain why `same` concentrates on one partition and how a hot key limits parallelism. `none` does not mean “a random partition per record” in every implementation; observe the client strategy rather than assuming one.

### C. Acknowledgment behavior

```powershell
go run ./cmd/kafka-load --count 1000 --acks 0 --idempotent=false --retries 2
go run ./cmd/kafka-load --count 1000 --acks 1 --idempotent=false --retries 2
go run ./cmd/kafka-load --count 1000 --acks all --idempotent=true --retries 2
```

Compare returned failures and elapsed time. A successful `acks=0` callback is not evidence that Kafka stored the record because there was no broker response. On this one-broker setup, the `all` result cannot demonstrate follower durability. Later, repeat these experiments with multiple brokers and controlled ISR changes.

### D. Linger and batches

Hold count, key mode, payload, acks, and compression fixed; vary only linger:

```powershell
go run ./cmd/kafka-load --count 10000 --payload-bytes 512 --key-mode tasks --linger 0ms
go run ./cmd/kafka-load --count 10000 --payload-bytes 512 --key-mode tasks --linger 20ms
go run ./cmd/kafka-load --count 10000 --payload-bytes 512 --key-mode tasks --linger 100ms
```

Compare average batch size, batch count, throughput, and elapsed time. Larger linger may build larger batches at the cost of waiting; high throughput may fill batches before the linger expires. With one hot key, all queued records use one partition and can build a larger per-partition batch. Record the trade-off you observe rather than expecting one setting to always win.

### E. Compression

The synthetic padding is deliberately repetitive so you can see compression clearly. Keep other settings fixed:

```powershell
go run ./cmd/kafka-load --count 5000 --payload-bytes 2048 --compression none
go run ./cmd/kafka-load --count 5000 --payload-bytes 2048 --compression snappy
go run ./cmd/kafka-load --count 5000 --payload-bytes 2048 --compression gzip
go run ./cmd/kafka-load --count 5000 --payload-bytes 2048 --compression zstd
```

Compare compressed bytes, uncompressed bytes, ratio, and throughput. This repeated `x` payload is unusually compressible; real event distributions can have very different results. More compression is not automatically better if CPU becomes the bottleneck.

### F. Batch size cap

Vary only the batch cap while using the same large, asynchronous burst:

```powershell
go run ./cmd/kafka-load --count 10000 --payload-bytes 1024 --batch-bytes 16384 --linger 20ms
go run ./cmd/kafka-load --count 10000 --payload-bytes 1024 --batch-bytes 262144 --linger 20ms
go run ./cmd/kafka-load --count 10000 --payload-bytes 1024 --batch-bytes 1000012 --linger 20ms
```

Compare actual average batch records and bytes. Larger caps can reduce request overhead for high-volume partitions, while using more producer/broker memory and allowing larger units to be retried. The record count per batch also depends on record size and partition distribution.

### G. Retry and broker interruption

Use a long enough timeout to let you restart Kafka during the run. In terminal 1, start a large but bounded burst:

```powershell
go run ./cmd/kafka-load --count 100000 --payload-bytes 256 --acks all --idempotent=true --retries -1 --delivery-timeout 60s --flush-timeout 90s
```

While it is running, use terminal 2 to interrupt and restore the broker:

```powershell
docker compose stop kafka
docker compose start kafka
```

Observe whether the command recovers, how long it waits, and whether records ultimately succeed or fail. Repeat with a finite retry limit and idempotence disabled. A lost acknowledgment can make non-idempotent retry results ambiguous. Timing a local shutdown may not reliably create that exact failure window every run; record whether the experiment actually hit an in-flight produce request.

## Inspect records without changing the API consumer's offsets

Use Kafka's command-line console consumer in a disposable diagnostic group:

```powershell
docker exec task_manager_kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic task-events-load --from-beginning --max-messages 10 --group inspect-load-$((Get-Random)) --property print.key=true --property print.partition=true --property print.offset=true
```

The diagnostic group has its own offsets. Each record value includes its unique `event_id`; if a broker retry appended a duplicate, two records may have the same event ID. This is how to distinguish a duplicate Kafka append from two application requests that created different event IDs.

Keep `task-events-load` for the next practice session. When you want a clean lab topic, delete it explicitly with `go run ./cmd/kafka-admin topic-delete -name task-events-load` and recreate it with the setup steps.

## Experiment notes

Fill a row after each comparison:

| Run | Settings changed | Records/sec | Avg records/batch | Compressed/uncompressed bytes | Partition distribution | Failures/observations |
| --- | --- | ---: | ---: | ---: | --- | --- |
| Baseline |  |  |  |  |  |  |
| Partitioning |  |  |  |  |  |  |
| Acknowledgments |  |  |  |  |  |  |
| Linger |  |  |  |  |  |  |
| Compression |  |  |  |  |  |  |
| Batch size cap |  |  |  |  |  |  |
| Broker interruption |  |  |  |  |  |  |

## What Level 2 does not prove

- A single broker cannot prove replica durability, ISR failover, or high availability.
- A successful producer result is only as meaningful as its acknowledgment mode and broker configuration.
- Idempotence covers the Kafka producer's own retry protocol, not database writes, external side effects, or a repeated HTTP request.
- A load benchmark measures this local machine, broker, topic, payload, and client configuration. It is a learning measurement, not a production capacity claim.

## Checkpoint before Level 3

Be able to explain in your own words:

1. What `acks=0`, `acks=1`, and `acks=all` each wait for, and why `all` is not strong replication in this one-broker cluster.
2. How a key influences partition selection and the exact scope of Kafka ordering.
3. Why a hot key limits partition-level parallelism.
4. Why asynchronous bursts and linger can produce larger batches, and how you observed this in the batch hook.
5. What compression changed in bytes and throughput for your chosen payload.
6. What idempotence protects during a producer retry, and what it cannot deduplicate.
7. What happened when the broker was interrupted, including whether the failure hit an in-flight request.
