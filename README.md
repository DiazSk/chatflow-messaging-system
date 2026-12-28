# ChatFlow

![Java](https://img.shields.io/badge/Java-21-orange)
![Kafka](https://img.shields.io/badge/Kafka-4.3-231F20)
![Cassandra](https://img.shields.io/badge/Cassandra-5.0-1287B1)
[![CI](https://github.com/DiazSk/chatflow-messaging-system/actions/workflows/ci.yml/badge.svg)](https://github.com/DiazSk/chatflow-messaging-system/actions/workflows/ci.yml)

A real-time chat backend in Java that does not lose a message it said was saved. Built on Kafka, Cassandra and Redis, and tested by killing each part of it while messages flow.

My first version, on RabbitMQ and MySQL, told clients "saved" too early. I wrote a test that shows it, rebuilt the system around that one promise, and moved the old data over without stopping the old version.

## Results

| | v1: RabbitMQ, MySQL | v2: Kafka, Cassandra, Redis |
|---|---|---|
| Confirmed messages lost when the service that stores them is killed under heavy load | **463 to 13,900** of 240,000, at 20,000/s | **0** of 100,000, at 10,000/s |
| Lost in 109 test runs, 104 with a failure, on three copies of Kafka and Cassandra | not built for it | **0** of 1,050,990 |
| Stored per second at 20,000/s sent, on one laptop | **18,408** | 11,042 |
| Half of messages confirmed within, at 20,000/s | 710 ms | **4.5 ms** |
| Memory in use | **0.9 GB** | 2.2 GB, or 4.9 GB with three copies |

- **Safety has a price:** v2 stores fewer messages per second and needs more memory. Messages it cannot store yet wait in Kafka.
- **Moving the data:** 420,261 messages went from MySQL to Cassandra through Debezium while v1 kept running, and matched by count and checksum, although I crashed Debezium, Kafka and the storing service on the way.
- **The tests found real bugs**, such as live messages arriving 18 seconds late after a Redis crash. [Five of them, with causes and fixes](ARCHITECTURE.md#three-nodes).

[All results, with the failures and limits](docs/results.md).

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/images/architecture-dark.svg">
  <img src="assets/images/architecture.svg" alt="Clients send messages to two gateways, which reply only once Kafka has saved them. Three consumers read Kafka independently: fanout delivers live through Redis Pub/Sub, analytics counts in Redis, history stores in Cassandra. An API serves history and counts over HTTP.">
</picture>

- **Saving:** the gateway replies "success" only once Kafka has the message. `history` marks a message as done only once Cassandra has it on disk. Storing a message twice changes nothing, because its key comes from the message.
- **Live delivery:** every message goes to both gateways, so people in one room can be on different servers. After any interruption, clients are told to fetch what they missed.
- **Counting:** Redis changes a counter and the position in Kafka it stands for in one step, so a message delivered twice is counted once.
- **Moving from v1:** Debezium streams v1's MySQL changes into Kafka, and `migrate` stores them in Cassandra while v1 keeps running.

[ARCHITECTURE.md](ARCHITECTURE.md) explains what happens when each part fails. Two decisions, with what they cost: [why Kafka over Redis Streams](docs/decisions/kafka-over-redis-streams.md) and [why Cassandra over Postgres](docs/decisions/cassandra-over-postgres.md).

**Known limits:** there is no login. Redis has one copy, so live delivery pauses while it is down. A client that retries after an error can create a second copy of its message, marked with the same `clientMessageId`. The default setup below runs one copy of everything, so a dead disk loses data.

## Run it

Needs only Docker:

```bash
docker compose up -d --build --wait
```

Connect to one room on both gateways, `ws://localhost:8080/chat/room1` and `ws://localhost:8084/chat/room1`, and send:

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

### AWS

[`infra/`](infra/) has the Terraform for AWS: three Kafka and three Cassandra servers across three zones, the services on ECS Fargate, ElastiCache, and a load balancer. A test applies it to [Floci](https://github.com/floci-io/floci), an AWS emulator, sends messages through the load balancer and kills a Kafka and a Cassandra server on the way. [None were lost](docs/results.md#the-aws-setup-on-an-emulator). A version on plain servers, without ECS and ElastiCache, also ran on real AWS: [0 of 144,734 confirmed messages were lost](docs/results.md#on-real-aws) while servers were crashed and switched off. [How to use it](infra/README.md).

### v1, and moving from it

```bash
docker compose -f compose.v1.yml up -d --build --wait
```

v1's gateway listens on `ws://localhost:18080/chat/room{1-20}`. With it running, start the copy, then compare the two databases:

```bash
docker compose -f compose.yml -f compose.migrate.yml up -d --build --wait
docker compose -f compose.yml -f compose.migrate.yml run --rm check
```

When the check says `OK`, send people to v2's gateways, stop v1's gateway once its last messages are stored, and run the check once more. Then stop `debezium` and `migrate`. All of this together needs about 5.5 GB of memory for Docker.

## Testing

Needs Java 21, Maven 3.9 and a running Docker. The tests start a real Kafka, Cassandra, Redis and MySQL, and cover replays, failed writes, outages, two consumers fighting over the same messages, clients that stop reading and a 120,000-message backlog:

```bash
mvn verify
```

The loss test numbers every message and records which ones were confirmed. Halfway through it breaks something, then compares that list with the database, the counters and what a second client received:

```bash
mvn -f load-testing/custom-client package
./load-testing/ledger-run.sh v2 kill-history 2000 10      # version, fault, messages per second, seconds
./load-testing/ledger-run.sh v1 kill-processor 20000 12
```

These need only Docker, except for the migration test, which needs the client built above. With `DOCKER_HOST=ssh://user@host`, `chaos.sh` and `benchmark.sh` run on another machine:

```bash
./load-testing/chaos.sh           # breaks each part of the three-node stack, 3 times each
./load-testing/benchmark.sh       # speed of v1, v2 and v2 with three nodes; removes a running stack and its data first
./load-testing/migration-run.sh   # crashes each part of the move from v1 to v2
```

## Modules

| Module | What it does |
|---|---|
| [`gateway-server/`](gateway-server/) | WebSocket entry point: checks messages, saves them to Kafka, replies, delivers live messages |
| [`message-processor/`](message-processor/) | One program, with the service chosen by `ROLE`: `history`, `fanout`, `analytics`, `api`, and `migrate` and `check` for the move from v1 |
| [`chat-common/`](chat-common/) | The message format, topics and channels they share |
| [`load-testing/`](load-testing/) | The loss tests, their client and all raw results |
| [`infra/`](infra/) | Terraform for AWS, and its test |

## Where this came from

I built v1 across the individual assignments of a distributed systems course (CS6650, Northeastern). For the final group assignment I proposed replacing RabbitMQ and MySQL with Kafka, Cassandra and Redis Pub/Sub. The group chose a different design. v2 is the one I proposed, and none of the group's code is in this repo. v1 is kept at the tag `v1-rabbitmq-mysql`, with [its design and known problems](docs/v1-architecture.md).

## License

See [LICENSE](LICENSE).
