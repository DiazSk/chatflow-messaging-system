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

"Heavy load" is 20,000 messages/s for v1 and 10,000 for v2. The consumer is v1's processor and v2's history service; the broker is RabbitMQ in v1 and Kafka in v2. v2 stored nothing twice. Both ran one copy of everything, on a laptop with Docker ([raw results](load-testing/results/)).

### With three copies of Kafka and Cassandra

v2 also has to deliver and count what it confirms. On three Kafka brokers and three Cassandra nodes I broke every part in turn, 109 runs at 1,000 messages/s. All 1,050,990 confirmed messages were stored once, counted once and received by a client on the other gateway.

| What was broken | Runs | What clients noticed, per 10,000 messages |
|---|---:|---|
| `history`, `analytics` or `api` killed | 15 | Nothing |
| Any one Cassandra node killed, or one down for 75 seconds | 20 | Nothing |
| Any one Kafka broker killed, or one down for 75 seconds | 21 | None refused; the slowest confirmation took 3 to 7 seconds |
| Redis killed | 5 | 1,054 to 1,375 arrived by catching up, 1 to 1.5 seconds late |
| `fanout` killed | 5 | Live messages up to 10 seconds late |
| The receiving gateway killed | 5 | About 2,100 arrived by catching up, about 2.3 seconds late |
| The sending gateway killed | 5 | About 1,700 not sent while reconnecting; 17 to 48 got no answer |
| Two of three Kafka brokers killed and restarted | 7 | None refused; the slowest confirmation took 4 to 7 seconds |
| Two of three Kafka brokers down for 75 seconds | 7 | About 4,100 refused, with an error. In half the tests that followed, the first messages after the outage were slow too ([why](ARCHITECTURE.md#three-nodes)) |
| Two of three Cassandra nodes killed, or down for 75 seconds | 14 | Nothing in 10 runs. In 4, half took over 3 seconds to confirm and 128 to 657 were refused: left over from the Kafka outage tested just before |

The other 5 runs broke nothing. I fixed [what these tests turned up](ARCHITECTURE.md#three-nodes) between rounds, and the final version passed all 20 cases.

In a 15-minute run at 2,000 messages/s, all 1,800,000 messages were confirmed, stored once and delivered. Half were confirmed within 5.5 ms and 99% within 65 ms.

[How the test works](#testing-for-message-loss), and [why v1 loses messages](docs/v1-architecture.md#known-problems).

## What it costs

Both versions on the same laptop (i7-13700HX, 24 threads, 7.6 GB for Docker), nothing broken, 15 seconds a run. Medians of 3 or 4 runs; no message was refused or lost.

| Messages sent per second | | v1 | v2 | v2, three copies |
|---:|---|---:|---:|---:|
| 5,000 | Stored per second | 5,000 | 4,994 | 4,983 |
| | Confirmed: half / 99% within | 4.2 / 4.4 ms | 3.8 / 11 ms | 6.4 / 76 ms |
| 10,000 | Stored per second | 10,000 | 9,879 | 8,376 |
| | Confirmed: half / 99% within | 2.2 / 4.0 ms | 4.0 / 34 ms | 7.7 / 91 ms |
| 20,000 | Stored per second | 18,408 | 11,042 | 8,183 |
| | Confirmed: half / 99% within | 710 / 1,721 ms | 4.5 / 68 ms | 9.7 / 120 ms |
| | Memory in use | 0.9 GB | 2.2 GB | 4.9 GB |

- **v1 stores more per second and needs less than half the memory.** The likely reasons: v2 writes each message to two tables, waits for the disk, and has one `history` service doing all of it.
- **v2 confirms faster under heavy load**, although a v1 confirmation promises less: v1 confirms before the message is safe.
- **Above what `history` can store, messages wait in Kafka.** They are confirmed and delivered live at full speed, and reach the database later.

All of it shares one machine, so these numbers compare the versions; they do not say what either would do on real servers.

## Moving v1's messages to v2 while v1 runs

[Debezium](https://debezium.io) copies v1's MySQL rows into Kafka, then follows new ones as v1 writes them, and v2 stores them in Cassandra. A separate check reads both databases and compares a count and a checksum for every room and day, and every user and month.

I ran this three times with 100,000 messages in v1 and about 500 more arriving every second, and killed Debezium partway through the copy, the service that stores the rows, Debezium again while it followed new rows, and Kafka. **All 420,261 messages, over the three runs, matched**, while v1 kept taking messages ([raw results](load-testing/results/migration.jsonl)). The check also has to be able to fail: when I changed one row in MySQL while Debezium was down, it named the room and the user, and passed again once Debezium was back. The only cost to v1: MySQL held writes for up to 1.4 seconds each time Debezium started copying.

[How it works and what it does not cover](ARCHITECTURE.md#moving-from-v1-without-stopping-it).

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

1. The gateway replies "success" only after Kafka confirms it has the message. If Kafka is unreachable or does not confirm within 12 seconds, the client gets an error and can retry. With a single Kafka, about 8,100 of 20,000 messages were refused this way while it restarted; with three, none.
2. The history consumer writes each batch to Cassandra, then marks it done in Kafka. If it crashes in between, the batch is written again.
3. Writing a message twice changes nothing, because its database key comes from the message itself.
4. If Cassandra is down, the consumer keeps retrying and the messages wait in Kafka, for up to 7 days.
5. Cassandra confirms a write only once its commit log is on disk. With its default setting, killing it lost 58 of 24,000 confirmed messages.

**What this does not cover:** by default one copy of Kafka and Cassandra runs, so a dead disk or a power cut can lose data. The [three-node setup](#three-nodes) keeps three copies, but on one machine. Redis always has one copy. A client that retries after an error can create a second copy; both carry its `clientMessageId`, so readers can spot them.

## How v2 delivers and counts

- **Live messages** go from Kafka through Redis Pub/Sub to every gateway, so two people in a room can be on different servers. Redis keeps no copy, so after any interruption the gateway tells clients to fetch what they missed from history.
- **Counters** per room and user are stored in Redis together with the position in Kafka they stand for. Both change in one step, so a message delivered twice is counted once.

[ARCHITECTURE.md](ARCHITECTURE.md) explains how each part behaves when something fails.

## Modules

| Module | What it does |
|---|---|
| [`chat-common/`](chat-common/) | The message format, topics and channels shared by all services |
| [`gateway-server/`](gateway-server/) | WebSocket entry point: validates messages, saves them to Kafka, replies, delivers live messages |
| [`message-processor/`](message-processor/) | Four services in one program, chosen by `ROLE`: `history`, `fanout`, `analytics` and `api`. Also `migrate` and `check`, which move v1's messages |
| [`load-testing/`](load-testing/) | The loss test, its client and all raw results |

## Prerequisites

- **Docker** to run it
- **Java 21** and **Maven 3.9** to build and test it

## Build

```bash
mvn verify
```

Needs Java 21 and a running Docker: the tests start a real Kafka, Cassandra and Redis. They also start MySQL, for the migration check. They cover replays, failed writes, outages of each, two consumers fighting over the same messages, clients that stop reading and a 120,000-message backlog.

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

### Three nodes

Three Kafka brokers and three Cassandra nodes. Needs about 6 GB of memory for Docker, and an empty start:

```bash
docker compose down -v
export COMPOSE_FILE=compose.yml:compose.cluster.yml
docker compose up -d --build --wait
```

### v1

```bash
docker compose -f compose.v1.yml up -d --build --wait
```

The gateway listens on `ws://localhost:18080/chat/room{1-20}` and the metrics API on `http://localhost:19091/api/all`. Memory limits add up to about 1.5 GB.

### Moving from v1 to v2

With v1 running, start the copy, then compare the two databases:

```bash
docker compose -f compose.yml -f compose.migrate.yml up -d --build --wait
docker compose -f compose.yml -f compose.migrate.yml run --rm check
```

When the check says `OK`, send people to v2's gateways, stop v1's gateway once its last messages are stored, and run the check once more. Then stop `debezium` and `migrate`. All of this together needs about 5.5 GB of memory for Docker.

The test that crashes each part of the move needs the client jar from [below](#testing-for-message-loss) and about 4 GB:

```bash
./load-testing/migration-run.sh
```

## Testing for message loss

```bash
mvn -f load-testing/custom-client package
./load-testing/ledger-run.sh v2 kill-history 2000 10      # version, fault, messages per second, seconds
./load-testing/ledger-run.sh v1 kill-processor 20000 12
```

The client numbers every message and records which ones the gateway acknowledged. The script breaks something halfway through, waits for the pipeline to settle, and compares that list with the database. For v2 it also listens on the second gateway, as a real client would, and checks that every confirmed message arrives and that the counters match. Results are appended to [`load-testing/results/`](load-testing/results/).

Two scripts run it many times. Both need only Docker, and `DOCKER_HOST=ssh://user@host` runs them on another machine:

```bash
./load-testing/chaos.sh        # breaks each part of the three-node stack, 3 times each
./load-testing/benchmark.sh    # speed of v1, v2 and v2 with three nodes
```

`benchmark.sh` first removes any running ChatFlow stack and its data.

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
