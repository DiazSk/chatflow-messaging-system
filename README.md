# ChatFlow Messaging System

A real-time chat backend in Java: a WebSocket gateway, a message broker, batched persistence and a cached read path.

**Status:** v1 (RabbitMQ and MySQL) works, but it can lose messages it told clients were saved. This repo measures that loss, and v2 is being built to remove it. v1 stays available at the tag `v1-rabbitmq-mysql`.

| What was broken | Messages acknowledged | Of those, never stored |
|---|---:|---:|
| Nothing | 240,000 | 0 |
| Processor killed under heavy load (3 runs) | 240,000 each | 463 to 13,900 |
| RabbitMQ killed (3 runs) | about 19,000 each | 7 to 18 |
| Processor down for 75 seconds (1 run) | 40,000 | 16,833 |

Measured on a laptop with Docker. [How the test works](#testing-for-message-loss), and [why v1 loses them](ARCHITECTURE.md#known-problems).

## Where this came from

I built v1 across the individual assignments of a distributed systems course (CS6650, Northeastern). For the final group assignment I proposed replacing RabbitMQ and MySQL with Kafka, Cassandra and Redis Pub/Sub. The group chose a different design. v2 is the one I proposed, and none of the group's code is in this repo.

![Java](https://img.shields.io/badge/Java-11+-orange)
![MySQL](https://img.shields.io/badge/MySQL-8.x-blue)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-Message_Broker-FF6600)
![Redis](https://img.shields.io/badge/Redis-Cache-red)

## Architecture (v1)

![Architecture-Diagram](/assets/images/architecture_diagram.png)

*The 70/30 split and 80% cache hit rate on the diagram were design targets, not measurements.*

**CQRS-inspired architecture** with separate read and write paths, deployed on 7 EC2 instances for the course load tests. The **write path** (green) flows through RabbitMQ → Consumer Pool → WriteBuffer → DB Writers (adaptive 500/2K/5K) → Writer Pool (HikariCP 10) → MySQL via JDBC :3306, with ON DUPLICATE KEY UPDATE to summary tables per batch. The **read path** (blue) flows through MetricsAPI → L1 Cache → Redis L2 (network hop to separate EC2) → StampedeGuard → Reader Pool (HikariCP 20, readOnly) → MySQL via JDBC :3306. On batch commit, the writer issues active **Redis DEL** (red dashed), routed left through the gap between write and read tiers to the Redis instance without crossing any node. Instance breakdown: 2 servers behind ALB, 1 RabbitMQ, 1 Consumer (t3.micro), 1 Redis (t3.micro), 1 MySQL (t3.small), 1 Client (t3.small).

## Modules

| Module                                     | Responsibility                                                                                                                                                                                                                                                                                                                   |
|--------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`gateway-server/`](gateway-server/)       | WebSocket entry point. Validates client messages, multiplexes per-room AMQP channels through `ChannelPool`, publishes to RabbitMQ via `RabbitMQPublisher`, trips a `CircuitBreaker` on broker failure.                                                                                                                           |
| [`message-processor/`](message-processor/) | RabbitMQ consumer pool → write-behind buffer → batched MySQL writes → WebSocket broadcast. Hosts `MetricsAPI` (REST), `RedisCacheAdapter` (L2), `StampedeGuard` (per-key lock), and `QueryCache` (L1). Adaptive batch sizing (500 / 2K / 5K) based on queue depth. Split HikariCP pools (writer=10, reader=20).                  |
| [`database/`](database/)                   | Squashed MySQL 8 schema in `01-init-schema.sql` (`messages`, `dead_letter_messages`, `user_message_summary`, `room_message_summary`) plus `provision-db.sh`, the env-driven IaC provisioner that installs MySQL, loads the schema, and applies production InnoDB tuning (1 GB buffer pool, batch-insert tuning, slow-query log). |
| [`deployment/`](deployment/)               | EC2 deployment automation: `build-and-deploy.sh` (build + scp), `run-message-processor.sh` (start with profile flags), and `EC2-DEPLOYMENT-GUIDE.md` (operator runbook).                                                                                                                   |
| [`load-testing/`](load-testing/)           | JMeter plans (`S1-baseline.jmx`, `S2-stress.jmx`, `E1-endurance.jmx`) plus a Maven Java client (`ClientMain`, `MessageGenerator`, `MetricsAPIClient`) for custom write-only load. Runner scripts wrap JMeter invocation and result download.                                                                                     |
| [`monitoring/`](monitoring/)               | `system-monitor.sh`: polls processor metrics and MySQL status. |

## Prerequisites

- **Docker**, or to run the services by hand:
- **Java 11+**
- **Maven 3.6+**
- **MySQL 8.x** with InnoDB
- **RabbitMQ 3.x / 4.x**
- **Redis 7.x** (optional — fail-open if absent)
- **Apache JMeter 5.6.3** (only for load testing)

## Build

Each module is a standalone Maven project. The shade plugin produces a self-contained jar.

```bash
mvn -f gateway-server/pom.xml clean package
mvn -f message-processor/pom.xml clean package
mvn -f load-testing/custom-client/pom.xml clean package
```

Or use the deployment helper:

```bash
bash deployment/build-and-deploy.sh
```

## Run

The whole v1 stack, with only Docker installed:

```bash
docker compose -f compose.v1.yml up -d --build --wait
```

The gateway listens on `ws://localhost:18080/chat/room{1-20}` and the metrics API on `http://localhost:19091/api/all`. Memory limits add up to about 1.5 GB. For EC2, see [the deployment guide](deployment/EC2-DEPLOYMENT-GUIDE.md).

The processor accepts four optimization profiles:

| Profile | Flags                   | What's active                            |
|---------|-------------------------|------------------------------------------|
| B0      | none                    | Baseline — direct MySQL, no caching      |
| O1      | `-Dredis.host=…`        | L1 + L2 caching with active invalidation |
| O2      | `-Dsummary.tables=true` | Pre-aggregated summary tables            |
| O12     | both                    | Combined                                 |

## Testing for message loss

```bash
mvn -f load-testing/custom-client/pom.xml package
./load-testing/ledger-run.sh kill-processor 20000 12   # fault, messages per second, seconds
```

The client numbers every message and records which ones the gateway acknowledged. The script breaks something halfway through, waits for the pipeline to settle, and compares that list with MySQL. Results are appended to [`load-testing/results/v1-ledger.jsonl`](load-testing/results/v1-ledger.jsonl).

## Course load tests (EC2, April 2026)

| Test | Messages | Gateway accepted | Reached MySQL |
|---|---|---|---|
| 500K | 500,000 | 19,687 msg/s | 100% |
| 1M | 1,000,000 | 21,091 msg/s | 99.98%, at roughly 2,600 msg/s |
| 5 × 500K | 2,500,000 | 20,521 msg/s | 100% |

The gateway accepts bursts much faster than MySQL stores them; the difference waits in the processor's memory. In the 1M run up to 586,516 messages were still waiting 30 seconds after sending ended.

**Correction:** this README used to claim 11,021 requests/s under a 70/30 read/write mix, and zero message loss. In that JMeter run 56.93% of requests failed, leaving about 4,750 successful requests/s, and all of them were reads. [ARCHITECTURE.md](ARCHITECTURE.md#performance-characteristics) has the full table with error rates.

With 1M rows stored, fetching a room's recent messages took 13 ms and a user's history 2 ms.

## Resilience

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
├── gateway-server/        WebSocket entry, RabbitMQ publisher
├── message-processor/     consumer pool, write-behind, broadcast, metrics API
├── database/              schema + provisioner
├── deployment/            EC2 build/deploy/run automation + runbook
├── load-testing/          loss tests, JMeter plans, Java client
├── monitoring/            live-poll script
├── compose.v1.yml         v1 stack for local runs
├── ARCHITECTURE.md        deeper component & data-flow doc
└── LICENSE
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for component-level deep dives.

## License

See [LICENSE](LICENSE).
