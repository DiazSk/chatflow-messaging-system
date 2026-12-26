# ChatFlow Messaging System

A real-time chat backend in Java: a WebSocket gateway, a message broker, batched persistence and a cached read path.

**Status:** v1 (RabbitMQ and MySQL) could lose messages it told clients were saved. v2 replaces its write path with Kafka and Cassandra, and the same tests now find no loss. Live delivery to other clients and the read API are not in v2 yet; the working v1 is at the tag `v1-rabbitmq-mysql`.

## Does a confirmed message survive a failure?

Messages a client was told were saved, but that never reached the database:

| What was broken | v1 lost | v2 lost |
|---|---:|---:|
| Nothing | 0 of 240,000 | 0 of 100,000 |
| Consumer killed, heavy load | 463 to 13,900 of 240,000 (3 runs) | 0 of 100,000 (1 run) |
| Consumer killed, 2,000 messages/s | 0 to 286 of 40,000 (3 runs, slowed MySQL) | 0 of 20,000 (3 runs) |
| Consumer down for 75 seconds | 16,833 of 40,000 | 0 of 40,000 |
| Message broker killed | 7 to 18 of about 19,000 (3 runs) | 0 of about 11,800 (3 runs) |
| Message broker down for 75 seconds | not tested | 0 of 11,802 |
| Database killed | not tested | 0 of 20,000 (3 runs) |
| Gateway killed | not tested | 0 of about 17,800 (3 runs) |

"Heavy load" is 20,000 messages/s for v1 and 10,000 for v2. The consumer is v1's processor and v2's history service; the broker is RabbitMQ in v1 and Kafka in v2. v2 stored nothing twice. Measured on a laptop with Docker ([raw results](load-testing/results/)). This tests safety, not speed: a fair speed comparison comes later.

[How the test works](#testing-for-message-loss), and [why v1 loses messages](ARCHITECTURE.md#known-problems).

## Where this came from

I built v1 across the individual assignments of a distributed systems course (CS6650, Northeastern). For the final group assignment I proposed replacing RabbitMQ and MySQL with Kafka, Cassandra and Redis Pub/Sub. The group chose a different design. v2 is the one I proposed, and none of the group's code is in this repo.

![Java](https://img.shields.io/badge/Java-21-orange)
![Kafka](https://img.shields.io/badge/Kafka-4.3-231F20)
![Cassandra](https://img.shields.io/badge/Cassandra-5.0-1287B1)
[![CI](https://github.com/DiazSk/chatflow-messaging-system/actions/workflows/ci.yml/badge.svg)](https://github.com/DiazSk/chatflow-messaging-system/actions/workflows/ci.yml)

## How v2 saves a message

```
client ──▶ gateway ──▶ Kafka ──▶ history consumer ──▶ Cassandra
   ◀── "success" ◀──────┘             └── marks the batch done only after it is stored
```

1. The gateway replies "success" only after Kafka confirms it has the message. If Kafka is unreachable or does not confirm within 12 seconds, the client gets an error and can retry. With the single Kafka here, about 8,100 of 20,000 messages were refused this way while it restarted.
2. The history consumer writes each batch to Cassandra, then marks it done in Kafka. If it crashes in between, the batch is written again.
3. Writing a message twice changes nothing, because its database key comes from the message itself.
4. If Cassandra is down, the consumer keeps retrying and the messages wait in Kafka, for up to 7 days.
5. Cassandra confirms a write only once its commit log is on disk. With its default setting, killing it lost 58 of 24,000 confirmed messages.

**What this does not cover:** the local setup runs one copy of Kafka and Cassandra, so a dead disk or a power cut can still lose data. A client that retries after an error can create a second copy; both carry its `clientMessageId`, so readers can spot them.

## Architecture (v1)

![Architecture-Diagram](/assets/images/architecture_diagram.png)

*The 70/30 split and 80% cache hit rate on the diagram were design targets, not measurements.*

**CQRS-inspired architecture** with separate read and write paths, deployed on 7 EC2 instances for the course load tests. The **write path** (green) flows through RabbitMQ → Consumer Pool → WriteBuffer → DB Writers (adaptive 500/2K/5K) → Writer Pool (HikariCP 10) → MySQL via JDBC :3306, with ON DUPLICATE KEY UPDATE to summary tables per batch. The **read path** (blue) flows through MetricsAPI → L1 Cache → Redis L2 (network hop to separate EC2) → StampedeGuard → Reader Pool (HikariCP 20, readOnly) → MySQL via JDBC :3306. On batch commit, the writer issues active **Redis DEL** (red dashed), routed left through the gap between write and read tiers to the Redis instance without crossing any node. Instance breakdown: 2 servers behind ALB, 1 RabbitMQ, 1 Consumer (t3.micro), 1 Redis (t3.micro), 1 MySQL (t3.small), 1 Client (t3.small).

## Modules

| Module | v2 |
|---|---|
| [`chat-common/`](chat-common/) | The message format and Kafka topics shared by both services |
| [`gateway-server/`](gateway-server/) | WebSocket entry point: validates messages, saves them to Kafka, replies |
| [`message-processor/`](message-processor/) | `com.chatflow.history`: copies messages from Kafka to Cassandra ([schema](message-processor/src/main/resources/schema.cql)) |

In v1, at the tag:

| Module                                     | Responsibility                                                                                                                                                                                                                                                                                                                   |
|--------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`gateway-server/`](gateway-server/)       | WebSocket entry point. Validates client messages, multiplexes per-room AMQP channels through `ChannelPool`, publishes to RabbitMQ via `RabbitMQPublisher`, trips a `CircuitBreaker` on broker failure.                                                                                                                           |
| [`message-processor/`](message-processor/) | RabbitMQ consumer pool → write-behind buffer → batched MySQL writes → WebSocket broadcast. Hosts `MetricsAPI` (REST), `RedisCacheAdapter` (L2), `StampedeGuard` (per-key lock), and `QueryCache` (L1). Adaptive batch sizing (500 / 2K / 5K) based on queue depth. Split HikariCP pools (writer=10, reader=20).                  |
| [`database/`](database/)                   | Squashed MySQL 8 schema in `01-init-schema.sql` (`messages`, `dead_letter_messages`, `user_message_summary`, `room_message_summary`) plus `provision-db.sh`, the env-driven IaC provisioner that installs MySQL, loads the schema, and applies production InnoDB tuning (1 GB buffer pool, batch-insert tuning, slow-query log). |
| [`deployment/`](deployment/)               | EC2 deployment automation: `build-and-deploy.sh` (build + scp), `run-message-processor.sh` (start with profile flags), and `EC2-DEPLOYMENT-GUIDE.md` (operator runbook).                                                                                                                   |
| [`load-testing/`](load-testing/)           | JMeter plans (`S1-baseline.jmx`, `S2-stress.jmx`, `E1-endurance.jmx`) plus a Maven Java client (`ClientMain`, `MessageGenerator`, `MetricsAPIClient`) for custom write-only load. Runner scripts wrap JMeter invocation and result download.                                                                                     |
| [`monitoring/`](monitoring/)               | `system-monitor.sh`: polls processor metrics and MySQL status. |

## Prerequisites

- **Docker** to run it
- **Java 21** and **Maven 3.9** to build and test it
- **Apache JMeter 5.6.3**, only for the old v1 load plans

## Build

```bash
mvn verify
```

Needs Java 21 and a running Docker: the tests start a real Kafka and Cassandra. They cover replays, failed writes, a Cassandra outage, unreadable records and a 120,000-message backlog.

## Run

With only Docker installed:

```bash
docker compose up -d --build --wait
```

Send messages to `ws://localhost:8080/chat/room{1-20}`:

```json
{"userId": "42", "username": "alice", "message": "hi", "timestamp": "2026-01-02T03:04:05Z", "messageType": "TEXT", "clientMessageId": "optional"}
```

Then read them back:

```bash
docker compose exec cassandra cqlsh -e "SELECT created_at, username, message FROM chat.messages_by_room LIMIT 10"
```

Memory limits add up to about 2 GB.

### v1

```bash
docker compose -f compose.v1.yml up -d --build --wait
```

The gateway listens on `ws://localhost:18080/chat/room{1-20}` and the metrics API on `http://localhost:19091/api/all`. Memory limits add up to about 1.5 GB. For EC2, see [the deployment guide](deployment/EC2-DEPLOYMENT-GUIDE.md).

The v1 processor accepts four optimization profiles:

| Profile | Flags                   | What's active                            |
|---------|-------------------------|------------------------------------------|
| B0      | none                    | Baseline — direct MySQL, no caching      |
| O1      | `-Dredis.host=…`        | L1 + L2 caching with active invalidation |
| O2      | `-Dsummary.tables=true` | Pre-aggregated summary tables            |
| O12     | both                    | Combined                                 |

## Testing for message loss

```bash
mvn -pl load-testing/custom-client package
./load-testing/ledger-run.sh v2 kill-history 2000 10      # version, fault, messages per second, seconds
./load-testing/ledger-run.sh v1 kill-processor 20000 12
```

The client numbers every message and records which ones the gateway acknowledged. The script breaks something halfway through, waits for the pipeline to settle, and compares that list with the database. Results are appended to [`load-testing/results/`](load-testing/results/).

## Course load tests (EC2, April 2026)

| Test | Messages | Gateway accepted | Reached MySQL |
|---|---|---|---|
| 500K | 500,000 | 19,687 msg/s | 100% |
| 1M | 1,000,000 | 21,091 msg/s | 99.98%, at roughly 2,600 msg/s |
| 5 × 500K | 2,500,000 | 20,521 msg/s | 100% |

The gateway accepts bursts much faster than MySQL stores them; the difference waits in the processor's memory. In the 1M run up to 586,516 messages were still waiting 30 seconds after sending ended.

**Correction:** this README used to claim 11,021 requests/s under a 70/30 read/write mix, and zero message loss. In that JMeter run 56.93% of requests failed, leaving about 4,750 successful requests/s, and all of them were reads. [ARCHITECTURE.md](ARCHITECTURE.md#performance-characteristics) has the full table with error rates.

With 1M rows stored, fetching a room's recent messages took 13 ms and a user's history 2 ms.

## Resilience (v1)

| Pattern                | Where                                | Behavior                                               |
|------------------------|--------------------------------------|--------------------------------------------------------|
| Circuit breaker        | `CircuitBreaker.java` (both modules) | 5 failures → OPEN, 15 s reset, soft-evict pool on trip |
| Dead-letter queue      | `dead_letter_messages` table         | Failed writes kept with original JSON; nothing replays them yet  |
| Idempotent writes      | UUID PK + `INSERT IGNORE`            | A message delivered twice is stored once               |
| Stampede guard         | `StampedeGuard.java`                 | Per-key `ReentrantLock` → at most 1 DB query per miss  |
| Split connection pools | HikariCP writer (10) / reader (20)   | Read path unaffected by write-side failures            |
| Fail-open Redis        | `RedisCacheAdapter.java`             | Redis down → fall through to MySQL                     |
| Active invalidation    | Redis `DEL` on batch commit          | Prevents stale-read window after write                 |

## Repository Layout

```plaintext
chatflow-messaging-system/
├── chat-common/           message format, Kafka topics
├── gateway-server/        WebSocket entry, Kafka publisher
├── message-processor/     history consumer, plus v1 classes until phase 2
├── database/              v1 MySQL schema + provisioner
├── deployment/            v1 EC2 scripts + runbook
├── load-testing/          loss tests, JMeter plans, Java client
├── monitoring/            live-poll script
├── compose.yml            v2 stack for local runs
├── compose.v1.yml         v1 stack for local runs
├── ARCHITECTURE.md        deeper component & data-flow doc
└── LICENSE
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for component-level deep dives.

## License

See [LICENSE](LICENSE).
