# Go + Apache Kafka Practical Learning Plan

## Purpose

Use the existing Task Management Backend as the learning application and build a small event-driven system around it. The goal is to understand Kafka by implementing, observing, and deliberately breaking each mechanism—not just to make the API publish messages.

The existing repo is a useful base: it has task lifecycle events, a PostgreSQL repository and transactor, background workers, structured logging, and Prometheus/Grafana. Its current `TaskEventWorkerPool` is an in-process queue; it is not durable and does not provide Kafka partitions, replication, consumer groups, or offsets. Kafka exercises will make those differences visible.

## Learning rules

- Complete the levels in order. For each level, write down: the problem, the Kafka mechanism, the guarantee it gives, its limits, and one failure you reproduced.
- Keep each exercise runnable and commit-sized. Update the run instructions and diagrams as behavior changes.
- Prefer a local single-broker KRaft setup initially. Add brokers only when studying replication and high availability.
- Pin Kafka and supporting image versions in Compose. Record the selected versions in the docs; avoid floating `latest` tags.
- Use an official Kafka Go client selected for the exercise, and hide it behind small producer/consumer interfaces so domain and HTTP code do not depend on client-specific types.
- Keep secrets and local broker data out of Git. Provide safe development defaults only in `.env.example`.
- For every failure experiment, state expected behavior before running it, then record what actually happened.

## Target architecture

```text
HTTP API ──> Task service ──> PostgreSQL
                  │                │
                  │          Outbox (later level)
                  │                │
                  └────────────────┴──> Kafka: task-events
                                            │
                              ┌─────────────┴──────────────┐
                              ▼                            ▼
                     audit/notification worker     task projection worker
                              │                            │
                         retry / DLT                 PostgreSQL read model
```

Start with direct publishing to learn producer and consumer mechanics, while explicitly documenting the database/publish dual-write gap. Replace that path with the transactional outbox before treating events as reliably integrated with task writes.

Suggested boundaries (adapt to the repo as implementation begins):

- `pkg/kafka`: client setup, producer/consumer adapters, configuration, and health/close behavior.
- `internal/events`: versioned event envelope and JSON/Schema Registry codec boundary.
- `internal/workers`: Kafka-backed consumers, retaining the in-memory pool only as a comparison or removing it once its role is clear.
- `internal/repositories`: outbox persistence and consumer idempotency persistence.
- `cmd/worker`: separately runnable worker process, distinct from the HTTP API so scaling and restarts can be practiced independently.
- `deploy/kafka`: local single-broker and multi-broker Compose profiles/configuration, plus optional monitoring assets.
- `docs/kafka-labs`: experiment results, commands, expected observations, and architecture decisions.

These are proposed boundaries, not a requirement to create all directories up front. Add only what the current level needs.

## Level 0 — Baseline and local environment

**Build:** a reproducible local Kafka environment in Docker Compose, initially one KRaft broker, plus a tiny Go admin/diagnostic command.

**Steps:**

1. Review current API startup and worker lifecycle; record how the in-memory task events are produced and consumed.
2. Add Kafka as a separately named Compose service (and a named volume for broker data). Select and pin an official Kafka image/version, configure KRaft for local development, expose a host listener and a Compose-network listener, and add a health check.
3. Keep existing services working when Kafka is intentionally unavailable until the API is made Kafka-dependent in a later exercise. Document startup, status, logs, stop, and clean-reset commands.
4. Add a Go command that checks connectivity and prints cluster metadata. Add commands or docs to create, describe, and delete a development topic.

**Understand:** container networking, advertised listeners, broker ID, KRaft controller/broker roles, metadata, topic configuration, and persistence across container restart.

**Checkpoint:** start the broker from a clean checkout, create `task-events` with multiple partitions, inspect it, restart the container, and explain which state persisted. Confirm the API still runs without Kafka.

## Level 1 — First event, producer, consumer, and record format

**Build:** a standalone Go producer and consumer for `task-events`; publish a task event when a task is created and log it from a separately launched worker.

Define a versioned envelope with at least `event_id`, `event_type`, `occurred_at`, `schema_version`, and a payload. Use JSON first. Put `task_id` in the Kafka key and include useful headers such as content type and correlation ID.

**Understand:** record key/value/headers/timestamp, serialization, topic/partition/offset, producer buffer and flush, consumer polling, and why a successful produce acknowledgment matters.

**Checkpoint:** publish from the API or a CLI, consume from the worker, then inspect the topic with a command-line consumer. Restart the consumer and observe its starting position. Explain why the event is currently at risk if the database commit succeeds but publishing fails (or vice versa).

## Level 2 — Producer delivery, partitioning, ordering, and batching

**Build:** configurable producer modes and a repeatable load command. Experiment with `acks=0`, `acks=1`, and `acks=all`; retries; idempotent publishing; compression; batching/linger; and timeouts. Keep a reliable default separate from intentionally unsafe lab settings.

**Understand:** partition selection with and without a key, per-partition ordering, batching trade-offs, leader acknowledgment, producer retries, duplicate risk, idempotence scope, and hot keys.

**Experiments/checkpoint:**

- Publish interleaved events for several task IDs and verify that each key stays ordered while different keys may interleave.
- Compare keyed and unkeyed distribution across partitions.
- Load-test batch and compression settings and compare throughput/latency.
- Interrupt the broker during publishing and record errors, retries, duplicates, and recovery behavior.
- Explain precisely what producer idempotence does and does not guarantee.

## Level 3 — Consumer groups, assignment, offsets, and rebalancing

**Build:** configurable group ID and instance identity; manual offset commits only after successful processing; graceful shutdown that finishes or safely abandons in-flight work.

**Understand:** group membership, partition assignment, maximum useful consumer parallelism, committed offsets, offset reset policy, heartbeat/session behavior, rebalances, and the relationship between processing completion and commit.

**Experiments/checkpoint:**

- Run one, then two, then more consumers in one group; observe partition ownership and idle consumers.
- Run consumers with distinct group IDs and observe independent reads.
- Kill a worker during processing and during shutdown; inspect replay and committed offsets.
- Add partitions and observe reassignment. Explain how increasing partition count can affect keyed ordering over time.
- Compare auto-commit with manual commit using a deliberately slow handler.

## Level 4 — Delivery semantics and idempotent business effects

**Build:** a consumer that persists processed event IDs and applies an effect in one PostgreSQL transaction. Add a controlled crash/failure switch at each processing boundary.

**Understand:** at-most-once, at-least-once, and effectively-once outcomes; why Kafka offsets and an external database transaction are separate; duplicate delivery; idempotency keys; deduplication retention; and the actual boundary of Kafka transactions.

**Experiments/checkpoint:** crash before effect, after effect but before offset commit, and after commit. Verify database state and replay behavior. Prove that event-ID deduplication prevents duplicate business effects. Explain why this is effectively-once for the chosen database operation, not a universal exactly-once guarantee.

## Level 5 — Retry, backoff, poison messages, and dead-letter topics

**Build:** classify transient and permanent failures; bounded retries with exponential backoff and jitter; a retry topic strategy; a dead-letter topic (for example `task-events.dlt`); and an operator-readable failure envelope containing source topic/partition/offset, event ID, attempt, error, and timestamp.

**Understand:** blocking retries versus retry topics, ordering implications, retry amplification, poison events, DLT replay safety, and atomicity gaps while forwarding a failed record.

**Checkpoint:** inject transient failures that eventually succeed and a poison record that reaches the DLT. Prove later records are not silently lost, document whether ordering is preserved, and replay a corrected DLT record without duplicating the side effect.

## Level 6 — Database integration and transactional outbox

**Build:** an outbox table written in the same PostgreSQL transaction as a task change; a publisher that claims unsent rows safely, publishes them, and marks them sent; cleanup/retention policy; metrics for oldest pending event and publish failures.

**Understand:** the dual-write problem, atomic database commit, at-least-once outbox publication, duplicate handling, polling versus CDC trade-offs, ordering, and safe concurrent publisher instances.

**Checkpoint:** terminate the process between task commit and publish, and between publish and marking the outbox row sent. Verify eventual publication and deduplicated consumption. Run two outbox publishers and verify no event is lost (and document possible duplicates/order limits).

## Level 7 — Kafka transactions and exactly-once Kafka processing

**Build:** a consume-transform-produce worker that writes output records and commits consumed offsets in one Kafka transaction. Use `read_committed` on downstream consumers and a stable transactional identity strategy.

**Understand:** producer transactions, transactional IDs, fencing, abort/commit, isolation level, and the difference between atomic Kafka input/output and side effects in PostgreSQL or external APIs.

**Checkpoint:** force an abort after producing output and prove that a `read_committed` consumer cannot see the aborted output. Compare with `read_uncommitted`. Explain why the transactional outbox/idempotent DB pattern is still needed for external side effects.

## Level 8 — Replication, durability, broker failure, and KRaft operations

**Build:** a separate multi-broker KRaft Compose profile (typically three brokers for useful replication experiments), with replication factor, `min.insync.replicas`, and producer acknowledgment settings controlled by configuration. Keep single-broker setup fast for daily work.

**Understand:** leader/follower replicas, ISR, leader election, unclean election trade-off, controller quorum, metadata, recovery, and why a one-broker setup cannot demonstrate high availability.

**Experiments/checkpoint:**

- Inspect replica placement and ISR; stop a follower and observe ISR shrink/recovery.
- Stop a partition leader and observe election, producer errors/retries, and consumer recovery.
- With replication factor 3 and `min.insync.replicas` set appropriately, compare `acks=all` behavior as brokers become unavailable.
- Observe when writes are rejected to protect durability and when availability changes.
- Never infer production guarantees solely from the local Compose cluster; write down the limitations.

## Level 9 — Backpressure, throughput, and scaling

**Build:** a load generator, deliberately slow downstream handler, bounded processing concurrency, and knobs for batch size, poll limits, and worker count. Track queue depth and processing duration.

**Understand:** consumer lag, throughput versus latency, partition-limited concurrency, poll/processing lifecycle, memory bounds, downstream saturation, and backpressure rather than unbounded goroutines.

**Checkpoint:** increase input rate beyond processing capacity, observe lag growth, throttle or scale consumers, and observe recovery. Compare adding consumers with adding partitions. Identify the first bottleneck and justify a safe concurrency setting.

## Level 10 — Observability and operational runbooks

**Build:** Kafka-specific application metrics and dashboards alongside the existing Prometheus/Grafana stack. Include producer success/error/retry/latency, consumer records and processing time, lag (using an appropriate exporter or supported client metrics), retry/DLT counts, outbox age/depth, and broker health/under-replicated partitions where available.

**Understand:** metric ownership (client, broker, exporter), useful labels without unbounded cardinality, alerts versus dashboards, and diagnosis from symptoms.

**Checkpoint:** create actionable alerts/runbook notes for growing lag, rising DLT volume, outbox backlog, broker unavailability, and under-replicated partitions. Inject each condition and follow the runbook to the cause.

## Level 11 — Contracts, schema evolution, and request/reply

**Build:** a documented event contract with compatibility rules. Start with JSON and explicit versioning; then optionally add a Schema Registry and a schema format (Avro, Protobuf, or JSON Schema). Add a request/reply demo only after understanding correlation IDs, reply topics, timeout, and late replies.

**Understand:** backward/forward/full compatibility, optional fields and defaults, consumer-driven evolution, schema ownership, correlation, and why request/reply over Kafka differs from ordinary HTTP calls.

**Checkpoint:** deploy old and new producer/consumer contract variants together; demonstrate a compatible evolution and reject/document an incompatible one. For request/reply, cover timeout and duplicate/late response behavior.

## Level 12 — Security and production-style deployment

**Build:** a secured local profile with TLS and SASL authentication, distinct API/producer and worker identities, topic/group ACLs, and secrets supplied through local environment/secret files excluded from Git. Document a production deployment checklist without pretending local Compose is production.

**Understand:** encryption in transit, authentication versus authorization, least privilege, certificate lifecycle, ACL resource patterns, listener separation, secret rotation, storage/network/resource sizing, rolling upgrades, backups/recovery expectations, and cluster capacity.

**Checkpoint:** verify authorized producer/consumer access, then demonstrate denied access to an unrelated topic or group. Rotate credentials/certificates using the documented process. Review configs for plaintext secrets and overly broad ACLs.

## Level 13 — Event-driven workflows and final capstone

**Build:** one complete workflow using the task domain: API command → PostgreSQL transaction + outbox → Kafka event → independent consumer group(s) → idempotent projection/notification effect → retry/DLT and observable recovery. Add a second service or consumer for a Saga exercise (for example task assignment plus a simulated capacity reservation) only after the basic workflow is reliable.

**Understand:** eventual consistency, choreography versus orchestration, compensating actions, event contracts, correlation/causation IDs, and operational ownership.

**Capstone acceptance checklist:**

- A task database change and outbox record commit atomically.
- A publisher restart cannot permanently lose committed events; duplicate publication is safe.
- Multiple consumer groups receive independent copies; members of one group divide partitions.
- A consumer crash results in safe replay and no duplicate business effect.
- Transient failures retry; poison events reach an inspectable DLT and can be replayed safely.
- Partition keys preserve the intended per-task ordering.
- Broker/consumer/outbox health and lag are visible, and a recovery runbook works.
- Security identities have only required permissions in the secured profile.
- The README explains guarantees and limitations, including where Kafka transactions stop and external effects begin.

## Suggested repository progression

Do not implement every level in one large change. A practical progression is:

1. Add `docs/kafka-labs/` notes and a local Kafka Compose profile.
2. Add a Go diagnostic/producer/consumer command and event contract.
3. Extract a Kafka adapter and add a separately runnable worker.
4. Add failure injection and manual offset handling.
5. Add idempotent PostgreSQL effects and retry/DLT handling.
6. Add outbox persistence and publisher.
7. Add transactional consume-transform-produce, multi-broker operations, metrics, schema tooling, and security as their levels are reached.

At each step, update `.env.example`, Compose health/dependency behavior, startup/shutdown handling, and documentation. Avoid making the HTTP API silently lose task functionality when Kafka is unavailable; make the selected availability behavior explicit and exercise it.

## Completion standard

You have mastered the practical foundations when you can explain and reproduce the behavior—not just name the settings—for producer acknowledgment and idempotence, key ordering and partitions, consumer assignment and offsets, duplicate processing and idempotency, retries/DLT, outbox publication, Kafka transactions, ISR/leader failure, backpressure/lag, observability, schema evolution, and security. For each, be able to describe the guarantee, failure boundary, trade-off, and an experiment that demonstrates it.
