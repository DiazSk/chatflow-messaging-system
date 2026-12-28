# Test results

Every number here comes from a file in [`load-testing/results/`](../load-testing/results/), which also has the error counts.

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

"Heavy load" is 20,000 messages/s for v1 and 10,000 for v2. The consumer is v1's processor and v2's history service; the broker is RabbitMQ in v1 and Kafka in v2. v2 stored nothing twice. Both ran one copy of everything, on a laptop with Docker ([raw results](../load-testing/results/)).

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
| Two of three Kafka brokers down for 75 seconds | 7 | About 4,100 refused, with an error. In half the tests that followed, the first messages after the outage were slow too ([why](../ARCHITECTURE.md#three-nodes)) |
| Two of three Cassandra nodes killed, or down for 75 seconds | 14 | Nothing in 10 runs. In 4, half took over 3 seconds to confirm and 128 to 657 were refused: left over from the Kafka outage tested just before |

The other 5 runs broke nothing. I fixed [what these tests turned up](../ARCHITECTURE.md#three-nodes) between rounds, and the final version passed all 20 cases.

In a 15-minute run at 2,000 messages/s, all 1,800,000 messages were confirmed, stored once and delivered. Half were confirmed within 5.5 ms and 99% within 65 ms.

[How the test works](../README.md#testing), and [why v1 loses messages](v1-architecture.md#known-problems).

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

## The AWS setup, on an emulator

[The Terraform](../infra/README.md) applied to Floci, with 10,000 messages sent through the load balancer at 500 a second. A Kafka and a Cassandra server were killed halfway. In both runs, every message was confirmed, stored once, counted once and delivered ([raw results](../load-testing/results/infra.jsonl)).

| CPU per service | Confirmed: half within | Slowest confirmation |
|---|---:|---:|
| A quarter | 158 ms | 6.3 s |
| One (what the Terraform now uses) | 11 ms | 4.1 s |

One run each, right after everything had started. Minutes later, without a failure, a quarter was as fast as one. This compares sizes on one laptop and does not predict speed on AWS.

## On real AWS

The [servers-only version](../infra/README.md#without-ecs-and-elasticache) of the Terraform: nine small servers in three zones behind the load balancer, December 2026. A client at home sent 500 messages a second for 20 to 30 seconds, and something broke halfway. Two runs each:

| What was broken | Confirmed messages lost | Confirmed: half within | Slowest confirmation |
|---|---:|---:|---:|
| Nothing | 0 of 25,000 | 79 to 88 ms | 0.2 to 0.4 s |
| One Kafka and one Cassandra killed; systemd restarts them | 0 of 30,000 | 80 to 82 ms | 3.1 to 3.3 s |
| A gateway and `history` killed; systemd restarts them | 0 of 29,734 | 77 to 79 ms | 0.2 to 0.3 s |
| One Kafka and one Cassandra server shut down | 0 of 30,000 | 77 to 78 ms | 0.4 to 0.5 s |
| The same two servers switched off at once | 0 of 30,000 | 78 to 80 ms | 3.0 to 3.1 s |

All 144,734 confirmed messages were stored once, counted once and delivered ([raw results](../load-testing/results/aws.jsonl)). About 72 ms of every confirmation is the trip between my home and AWS, so this is not a speed test. ECS and ElastiCache have still only run on the emulator, because the account allowed neither.

Only the load balancer and SSH answered from outside, and the load balancer only answered the address I had allowed.

**It found two bugs that the tests on one machine had not:**

- **A gateway that crashed came back without its port.** Linux kept the port busy while the old connections closed. The gateway stayed up and called itself healthy, so clients were sent to it for over an hour and a half. It now takes the port back at once, and exits if it cannot.
- **Two of the load balancer's three addresses led nowhere for some services.** Each only forwarded to servers in its own zone. They now forward to all zones.

**After a power cut, storing can pause for up to about half a minute.** `history` waits for answers from the server that is gone. Messages are still confirmed and wait in Kafka. My first power-cut run looked at the database during that pause and reported 1,756 of 15,000 missing; all of them were there shortly after. The test now waits until nothing is left in Kafka, and that run is not in the table.

## Moving v1's messages to v2 while v1 runs

[Debezium](https://debezium.io) copies v1's MySQL rows into Kafka, then follows new ones as v1 writes them, and v2 stores them in Cassandra. A separate check reads both databases and compares a count and a checksum for every room and day, and every user and month.

I ran this three times with 100,000 messages in v1 and about 500 more arriving every second, and killed Debezium partway through the copy, the service that stores the rows, Debezium again while it followed new rows, and Kafka. **All 420,261 messages, over the three runs, matched**, while v1 kept taking messages ([raw results](../load-testing/results/migration.jsonl)). The check also has to be able to fail: when I changed one row in MySQL while Debezium was down, it named the room and the user, and passed again once Debezium was back. The only cost to v1: MySQL held writes for up to 1.4 seconds each time Debezium started copying.

[How it works and what it does not cover](../ARCHITECTURE.md#moving-from-v1-without-stopping-it).

## v1 course load tests (EC2, April 2026)

| Test | Messages | Gateway accepted | Reached MySQL |
|---|---|---|---|
| 500K | 500,000 | 19,687 msg/s | 100% |
| 1M | 1,000,000 | 21,091 msg/s | 99.98%, at roughly 2,600 msg/s |
| 5 × 500K | 2,500,000 | 20,521 msg/s | 100% |

The gateway accepts bursts much faster than MySQL stores them; the difference waits in the processor's memory. In the 1M run up to 586,516 messages were still waiting 30 seconds after sending ended.

**Correction:** the README used to claim 11,021 requests/s under a 70/30 read/write mix, and zero message loss. In that JMeter run 56.93% of requests failed, leaving about 4,750 successful requests/s, and all of them were reads. [The v1 document](v1-architecture.md#performance-characteristics) has the full table with error rates.

With 1M rows stored, fetching a room's recent messages took 13 ms and a user's history 2 ms.
