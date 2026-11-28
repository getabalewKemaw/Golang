# Level 0 — Local Kafka, KRaft, listeners, and topic metadata

## What this level adds

- `kafka` is an opt-in Compose profile, so a normal `docker compose up` does not start it. It uses Apache's official Kafka image pinned to `4.4.0` and stores broker data in the named `kafka_data` volume.
- The broker runs as both a Kafka broker and a KRaft controller. This is a convenient one-node development topology; it is not highly available and is not a production layout.
- Two client listeners solve two different network paths: Go running on the host connects to `localhost:9094`; containers on the Compose network connect to `kafka:9092`.
- `cmd/kafka-admin` is a tiny Go diagnostic/admin tool. It can fetch broker metadata and create, describe, or delete a topic. It is only run when requested and does not participate in API startup.
- The Task API remains independent: its current task-event worker pool is an in-memory Go channel with three goroutines. It can drop events when its buffer fills and loses queued events on process termination. This level does not replace or change it.

## Start Kafka by itself

From the repository root in PowerShell:

```powershell
cdocker compose ps kafka
docker compose logs -f kafka
```

Wait until the service reports healthy. Stop following logs with `Ctrl+C` (this stops log viewing, not the container). Stop Kafka with:

```powershell
docker compose stop kafka
```

Start it again with `docker compose start kafka` or `docker compose up -d kafka`.

## Check metadata and create a multi-partition topic

The default bootstrap address is `localhost:9094`; override it with `KAFKA_BOOTSTRAP_SERVERS` if needed.

```powershell
go run ./cmd/kafka-admin check
go run ./cmd/kafka-admin topic-create -name task-events -partitions 3
go run ./cmd/kafka-admin topic-describe -name task-events
```

The output from `check` should show one broker (node ID `1`) and a cluster ID. The topic description should show partitions `0`, `1`, and `2`, each with leader `1`. With one broker, the topic's replication factor is necessarily one: multiple partitions demonstrate partitioning, but do not provide broker-failure redundancy.

Delete the lab topic when you want to recreate it:

```powershell
go run ./cmd/kafka-admin topic-delete -name task-events
```

Deleting a topic is destructive to its records. This level has no business records yet, so the topic can be safely recreated for practice.

## Persistence and reset experiment

1. Create `task-events` and describe it.
2. Restart only the Kafka container: `docker compose restart kafka`.
3. Wait until healthy, then run `topic-describe` again. Topic metadata should still exist because the broker log directory is backed by `kafka_data`.
4. To erase the local broker state and start clean, run:

   ```powershell
   docker compose down
   docker volume rm golang_kafka_data
   docker compose up -d kafka
   ```

   Compose volume names are usually prefixed with the project name (`golang` for this checkout). Check the exact name with `docker volume ls` first if Compose uses a different project name. Removing the volume permanently removes the broker's local Kafka data.

## Confirm the API is independent

Kafka is deliberately not listed as a dependency of `api`. Existing Postgres and Redis services remain prerequisites for the API as before. To confirm Kafka is not required, stop Kafka and start the normal app stack:

```powershell
docker compose stop kafka
docker compose up -d postgres redis api
```

The API process should start without attempting to connect to Kafka. Its existing in-memory task event path is unchanged.

## Map the configuration to concepts

| Compose setting | What it means |
| --- | --- |
| `KAFKA_NODE_ID: 1` | Stable numeric identity for this broker/controller in the cluster. |
| `KAFKA_PROCESS_ROLES: broker,controller` | This one process serves client requests and participates in KRaft metadata quorum. Co-location is for local development. |
| `KAFKA_LISTENERS` | Network sockets on which Kafka accepts client, host, and controller traffic. `9093` is internal controller traffic, not an application bootstrap address. |
| `KAFKA_ADVERTISED_LISTENERS` | Addresses Kafka returns to clients in metadata. The host listener must advertise `localhost:9094` to host Go code; the container listener advertises `kafka:9092` to other Compose services. |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | KRaft quorum membership. Here node 1 is the only voter, so there is no controller failover. |
| `kafka_data:/var/lib/kafka/data` | Named volume holding Kafka log and metadata state across container replacement/restart. |
| replication-factor settings set to `1` | Internal topics can be created on a one-broker cluster. This is for the lab, not durable multi-broker operation. |

Kafka clients first connect to a bootstrap server, then receive metadata and connect to the addresses advertised for the relevant broker. A wrong advertised listener is a common reason that `localhost` bootstrap succeeds but later requests fail from inside Docker (or the reverse).

## What to be able to explain before Level 1

- Why is the advertised address different for host code and container code?
- What does a broker do, and what metadata role does the KRaft controller do?
- Why can a topic have three partitions on one broker but still have no broker redundancy?
- What survives a container restart, and what does removing `kafka_data` erase?
- Why does the API continue to start when Kafka is stopped?

## Useful references

- [Apache Kafka Docker guide](https://kafka.apache.org/44/getting-started/docker/) — official image and local container guidance.
- [franz-go](https://github.com/twmb/franz-go) — pure-Go Kafka client; `pkg/kadm` supplies common admin operations.
