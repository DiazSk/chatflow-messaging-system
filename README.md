# ChatFlow Messaging System

A real-time chat backend in Java, on Kafka, Cassandra and Redis. Any message it confirms is stored once, counted once and delivered, even when a service is killed.

**Status:** v1 (RabbitMQ and MySQL) could lose messages it told clients were saved. v2 replaces it, and the same tests now find no loss. v1 is kept at the tag `v1-rabbitmq-mysql`.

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

v2 also has to deliver and count what it confirms. In 33 more runs at 1,000 messages/s (one at 5,000), all 354,199 confirmed messages were stored once, counted once and received by a client on the other gateway:

| What was broken | Runs | What clients noticed |
|---|---:|---|
| Nothing | 3 | Median delivery 4 to 7 ms |
| `history`, `analytics` or `api` killed | 8 | Nothing |
| Cassandra killed | 3 | Nothing |
| Redis or the receiving gateway killed | 6 | About 1,000 messages of each run arrived by catching up, about a second late |
| `fanout` killed | 3 | Messages up to 10 seconds late |
| Kafka killed | 3 | About 4,150 of 10,000 messages refused, with an error |
| The sending gateway killed | 3 | About 1,100 of 10,000 not sent while reconnecting; 9 to 17 got no answer |
| `history`, `fanout`, Redis or the receiving gateway down for 75 seconds | 4 | With `history` down, nothing. Otherwise messages arrived once it was back |

[How the test works](#testing-for-message-loss), and [why v1 loses messages](docs/v1-architecture.md#known-problems).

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

## How v2 delivers and counts

- **Live messages** go from Kafka through Redis Pub/Sub to every gateway, so two people in a room can be on different servers. Redis keeps no copy, so after any interruption the gateway tells clients to fetch what they missed from history.
- **Counters** per room and user are stored in Redis together with the position in Kafka they stand for. Both change in one step, so a message delivered twice is counted once.

[ARCHITECTURE.md](ARCHITECTURE.md) explains how each part behaves when something fails.

## Modules

| Module | What it does |
|---|---|
| [`chat-common/`](chat-common/) | The message format, topics and channels shared by all services |
| [`gateway-server/`](gateway-server/) | WebSocket entry point: validates messages, saves them to Kafka, replies, delivers live messages |
| [`message-processor/`](message-processor/) | Four services in one program, chosen by `ROLE`: `history`, `fanout`, `analytics` and `api` |
| [`load-testing/`](load-testing/) | The loss test, its client and all raw results |

## Prerequisites

- **Docker** to run it
- **Java 21** and **Maven 3.9** to build and test it

## Build

```bash
mvn verify
```

Needs Java 21 and a running Docker: the tests start a real Kafka, Cassandra and Redis. They cover replays, failed writes, outages of each, two consumers fighting over the same messages, clients that stop reading and a 120,000-message backlog.

## Run

With only Docker installed:

```bash
docker compose up -d --build --wait
```

Connect to a room on each of the two gateways, `ws://localhost:8080/chat/room1` and `ws://localhost:8084/chat/room1`, and send:

```json
{"userId": "42", "username": "alice", "message": "hi", "timestamp": "2026-01-02T03:04:05Z", "messageType": "TEXT", "clientMessageId": "optional"}
```

The sender gets a "success" reply, and both connections get the message. Then read it back:

```bash
curl "http://localhost:9091/rooms/1/messages?limit=10"
```

```bash
curl "http://localhost:9091/stats/top?by=rooms"
```

### v1

```bash
docker compose -f compose.v1.yml up -d --build --wait
```

The gateway listens on `ws://localhost:18080/chat/room{1-20}` and the metrics API on `http://localhost:19091/api/all`. Memory limits add up to about 1.5 GB.

## Testing for message loss

```bash
mvn -f load-testing/custom-client package
./load-testing/ledger-run.sh v2 kill-history 2000 10      # version, fault, messages per second, seconds
./load-testing/ledger-run.sh v1 kill-processor 20000 12
```

The client numbers every message and records which ones the gateway acknowledged. The script breaks something halfway through, waits for the pipeline to settle, and compares that list with the database. For v2 it also listens on the second gateway, as a real client would, and checks that every confirmed message arrives and that the counters match. Results are appended to [`load-testing/results/`](load-testing/results/).

## v1 course load tests (EC2, April 2026)

| Test | Messages | Gateway accepted | Reached MySQL |
|---|---|---|---|
| 500K | 500,000 | 19,687 msg/s | 100% |
| 1M | 1,000,000 | 21,091 msg/s | 99.98%, at roughly 2,600 msg/s |
| 5 × 500K | 2,500,000 | 20,521 msg/s | 100% |

The gateway accepts bursts much faster than MySQL stores them; the difference waits in the processor's memory. In the 1M run up to 586,516 messages were still waiting 30 seconds after sending ended.

**Correction:** this README used to claim 11,021 requests/s under a 70/30 read/write mix, and zero message loss. In that JMeter run 56.93% of requests failed, leaving about 4,750 successful requests/s, and all of them were reads. [The v1 document](docs/v1-architecture.md#performance-characteristics) has the full table with error rates.

With 1M rows stored, fetching a room's recent messages took 13 ms and a user's history 2 ms.

## License

See [LICENSE](LICENSE).
