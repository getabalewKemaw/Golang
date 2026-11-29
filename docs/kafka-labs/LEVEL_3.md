# Level 3 — Consumer groups, offsets, and rebalancing

## Goal

Run several Go worker processes and observe Kafka divide partitions among them. Then connect handling success, offset commits, process shutdown, and replay.

This level changes the learning worker to **manual, synchronous commits after each valid event is handled**. It deliberately processes records serially so the relationship between processing order and committed offset is visible. It is an educational baseline, not a high-throughput worker design.

## What changed in the code

- [`pkg/kafka/consumer.go`](../../pkg/kafka/consumer.go) now has `ConsumerSettings`, a configurable constructor, assignment and revocation logs, and explicit per-record commits.
- [`cmd/kafka-worker/main.go`](../../cmd/kafka-worker/main.go) accepts `-group-id`, `-instance-id`, and `-processing-delay`, so you can start multiple worker processes and make the handling/commit window observable.
- Automatic commits are disabled. In this learning worker, “handling” means decoding and logging the event; it does not write to a database or call another service. Only after that demonstration handler completes does the worker commit its offset. A malformed event or commit failure stops the worker without advancing past that record.

The instance ID is used as the Kafka client ID and in logs. It is a label for identifying a process; it is **not** Kafka static membership and does not change the group assignment algorithm.


## Function-by-function code walkthrough

### `cmd/kafka-worker/main.go`

- **`main()`** takes no parameters. It passes the command-line arguments after the executable name (`os.Args[1:]`) to `run`. If `run` returns an error, `main` logs it and exits with status 1. This keeps process exit behavior at the outer edge of the program.
- **`run(args []string) error`** receives command-line arguments. It loads shared app configuration, defines and parses `-group-id`, `-instance-id`, and `-processing-delay`, creates a Kafka consumer, registers interrupt/termination signals in a context, logs the worker identity, and calls `Consumer.Run`. It returns setup, flag parsing, or runtime errors. `defer consumer.Close()` runs on normal return and on errors after consumer creation.


- **`envOr(name, fallback string) string`** looks up an environment variable. It returns the fallback when the value is empty. The worker uses `KAFKA_WORKER_INSTANCE_ID` for its default display identity; the command-line flag overrides that default.

### `pkg/kafka/consumer.go`

- **`ConsumerSettings`** groups the connection and worker values: `BootstrapServers` is the broker address to initially contact, `Topic` is the subscribed topic, `GroupID` identifies the shared group whose members divide partitions and offsets, `InstanceID` labels this process in logs/client metadata, and `ProcessingDelay` is an optional artificial per-record wait for experiments. A negative delay is rejected.
- **`NewConsumer(bootstrapServers, topic, groupID string) (*Consumer, error)`** preserves a simple constructor for existing callers. It fills in a default instance label and delegates to `NewConsumerWithSettings`. It returns a ready-to-poll wrapper or a validation/client construction error.
- **`NewConsumerWithSettings(settings ConsumerSettings) (*Consumer, error)`** checks that the required settings are present and the delay is not negative, then creates the franz-go client. `SeedBrokers` gives the initial broker address, `ClientID` sets the process label, `ConsumerGroup` joins the selected group, and `ConsumeTopics` subscribes to the topic. `ConsumeResetOffset(AtStart())` says where to begin only if the group has no valid committed offset. `DisableAutoCommit` leaves advancement under the worker's control. The assignment and revocation callbacks log which partitions Kafka gives to or removes from this instance. The method returns the wrapper or an error if validation/client creation fails.
- **`(consumer *Consumer) Run(ctx context.Context) error`** repeatedly calls `PollFetches` until the context is canceled. For each fetched record it decodes the event, logs that handling began, optionally waits for `ProcessingDelay`, logs the decoded event as handled, and then calls `CommitRecords` with a five-second commit context. If shutdown cancels the context during the artificial delay, it returns without committing that record. If decoding or committing fails, it returns an error and does not move the offset past that record. Unhandled fetched records remain uncommitted and can be replayed by the next group member.
- **`(consumer *Consumer) Close()`** closes the underlying franz-go client. Closing releases client resources and lets Kafka observe this member leaving the group, which can trigger a rebalance for its partitions.

## The offset rule

Kafka stores a **next offset** as the group's committed position. If a record at offset `12` was processed and committed, the stored position is normally `13`, the next record to read. A commit is progress bookkeeping; it does not delete the record from the topic.

The order in this lab is:

```text
poll record -> decode and handle -> commit its offset
```

If the worker crashes before the commit, Kafka can give the record to a worker again. That is a possible duplicate, which is safer than skipping an event. If it committed first and crashed before handling, the group could skip the event. The lab chooses the first order. It does not yet make an external database side effect idempotent; that is Level 4.

`earliest` (here `AtStart`) is only the fallback for a group without a usable committed position; it means the earliest record still retained, not data already removed by retention. Once a group has committed offsets, Kafka resumes from those offsets. A new group ID therefore starts from the beginning of retained data, while restarting the same group normally resumes its committed position.

## Start and observe one worker

Start Kafka and ensure `task-events` has multiple partitions:

```powershell
docker compose --profile kafka up -d kafka
go run ./cmd/kafka-admin topic-describe -name task-events
go run ./cmd/kafka-admin topic-create -name task-events-level3 -partitions 3
```

Start one worker with an explicit new group so the first read begins at the earliest retained record. This worker only logs events; it does not change application data:

```powershell
go run ./cmd/kafka-worker -group-id level3-demo -instance-id worker-a
```

Create a task through the API or produce events using the Level 1 workflow. Watch for `Kafka partitions assigned`, `consumed Kafka event`, and `Kafka event offset committed` logs. Stop the worker with `Ctrl+C`; its context stops polling and its deferred `Close` leaves the group.

## Consumer group experiments

### A. One, two, then more consumers in the same group

Open separate terminals and run:

```powershell
go run ./cmd/kafka-worker -group-id level3-demo -instance-id worker-a
go run ./cmd/kafka-worker -group-id level3-demo -instance-id worker-b
go run ./cmd/kafka-worker -group-id level3-demo -instance-id worker-c
go run ./cmd/kafka-worker -group-id level3-demo -instance-id worker-d
```

Start them one at a time. Observe revocation and new assignment messages. With a topic containing three partitions, at most three group members can actively own partitions at the same time. A fourth member is in the group but has no partition to consume until membership changes. The group coordinator assigns partitions; the worker does not choose them.

Create several tasks while all workers run. Record which instance logs each partition. A member gets exclusive ownership of a partition within the group at a time, but assignment can change during a rebalance. Different groups each receive their own copy of the topic stream.

### B. Different group IDs

Start two workers using separate group IDs:

```powershell
go run ./cmd/kafka-worker -group-id level3-a -instance-id group-a-worker
go run ./cmd/kafka-worker -group-id level3-b -instance-id group-b-worker
```

Publish one new task event. Both groups should consume it independently. Group IDs are independent progress ledgers; offsets committed by one group do not move the other group's position.

### C. Replay when killed before the next commit

Start a worker with a visible delay:

```powershell
go run ./cmd/kafka-worker -group-id level3-demo -instance-id slow-worker -processing-delay 20s
```

When `handling Kafka event` appears, press `Ctrl+C` before the delay ends. The worker notices cancellation, exits without committing the in-flight event, and closes its client. Restart a worker with the same group ID and observe the event replay. If the handling delay completes, `consumed Kafka event` and then `Kafka event offset committed` appear. This shows the at-least-once failure window and why downstream work must tolerate duplicates.

### D. Graceful shutdown and rebalance

Stop one of two same-group workers with `Ctrl+C`. Observe the group assign its partitions to the remaining worker. Restart it and observe another rebalance. Compare this with forcibly terminating the process: the coordinator detects an ungraceful loss after its session/heartbeat timeout, so reassignment may take longer.

### E. Add partitions

Use a disposable topic for this experiment so the API's normal `task-events` topic stays unchanged. In one terminal, point a worker at the lab topic:

```powershell
$env:KAFKA_TASK_EVENTS_TOPIC = "task-events-level3"
go run ./cmd/kafka-worker -group-id level3-partitions -instance-id partition-worker
```

In another terminal, send synthetic records there:

```powershell
go run ./cmd/kafka-load --topic task-events-level3 --count 30
```

Then increase the lab topic's partition count and observe reassignment:

```powershell
docker exec task_manager_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic task-events-level3 --partitions 4
```

Existing records are not redistributed. More importantly, a keyed producer may map a key to a different partition after the partition count changes. Thus per-partition ordering does not promise one permanent cross-change ordering lane for a key. The worker accepts the synthetic records because they use the same basic event envelope; they are only for this lab.

## Questions to answer before moving to Level 4

1. How does the same `group-id` differ from a different `group-id`?
2. Why can a topic with three partitions usefully run only three active group consumers?
3. What is the difference between a record's offset and the group's committed next offset?
4. When does `AtStart`/`earliest` matter, and when does the committed offset take over?
5. What failure window causes replay in the manual-commit flow? Why is that preferable to committing before handling?
6. What does the worker's `instance-id` label control, and what does it not control?
7. Why can adding a partition alter future routing for an existing key without moving old records?

Write down your observations, not just the expected answers. In particular, record the group ID, worker IDs, partition count, assigned partitions, and whether the last event was committed when you stopped a worker.
