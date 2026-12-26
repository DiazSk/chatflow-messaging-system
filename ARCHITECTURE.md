# Architecture

How v2 works and why. For the RabbitMQ and MySQL version, see [docs/v1-architecture.md](docs/v1-architecture.md).

```
             ┌───────────┐  save, then reply   ┌─────────────┐
 clients ◀──▶│ gateways  │────────────────────▶│    Kafka    │  chat.events, 12 partitions, keyed by room
             └───────────┘                     └──────┬──────┘
                   ▲                    ┌─────────────┼──────────────┐
                   │ live messages      ▼             ▼              ▼
                   │                 fanout       analytics       history
                   │                    │             │              │
                   └── Redis Pub/Sub ◀──┘             ▼              ▼
                                               Redis counters    Cassandra
                                                      └──────┬───────┘
 clients ◀───────────────── HTTP ─────────────────────────  api
```

The three consumers read the same topic independently. One can stop, fall behind or start again from the beginning without the others noticing.

## What is guaranteed

| | Guarantee | How |
|---|---|---|
| Saved | A message answered with "success" is in Cassandra once, even if any one process dies | The gateway replies after Kafka confirms. `history` marks a batch done after storing it. Database keys come from the message, so storing it again changes nothing |
| Counted | Counters equal the number of saved messages | The counters and the position in Kafka they stand for change together, in one Redis script |
| Delivered | A connected client gets every message in its room, live or by catching up, possibly more than once | `fanout` retries until Redis takes a message. After any interruption the gateway tells clients to catch up from history |

Not covered:

- `compose.yml` runs one copy of Kafka, Cassandra and Redis. A dead disk or a power cut can lose data. `compose.cluster.yml` runs three of Kafka and Cassandra, but on one machine. The [Terraform for AWS](infra/README.md) puts each on its own server, and has only run on an emulator.
- A client that retries after an error can create a second copy of its message. Both carry its `clientMessageId`, so readers can spot them.
- There is no login. Anyone who can reach the gateway can post as any user.

## Gateway

- **Never blocks on Kafka.** A send that cannot be queued at once is refused, and one that Kafka has not confirmed within 12 seconds is answered with an error. Waiting would stall every client that shares the WebSocket thread.
- **Works without Redis.** Messages are still accepted; only live delivery stops. `/health` shows this as `"live": false`.
- **Drops clients that stop reading.** A client with more than 10,000 unsent messages is disconnected, and catches up when it returns. This limits what one client can use (about 8 MB), not what many slow clients can use together.

## Live delivery and catching up

Redis Pub/Sub keeps nothing: a gateway that is not listening misses messages, and nobody is told. So the gateway sends `{"type":"resync"}` when a client connects, and to every client when its own connection to Redis comes back. The client then calls:

```
GET /rooms/{id}/messages?since=<time of the last message it has>
```

Two details keep this free of gaps:

- **The API waits for history.** A message can be in Kafka but not yet in Cassandra. The API looks up how far Kafka has got for that room and answers only once `history` has stored that much. If that takes more than 5 seconds it answers 503, and the client tries again.
- **Joining comes before "resync".** Anything saved after the API's check is therefore delivered live. The two overlap, and clients drop repeats by `messageId`.

`since` also reaches back 30 seconds further than asked, because the clocks of two gateways can differ and a message can take 12 seconds to save.

A client must not move its "last message" forward until a catch-up has finished. Otherwise a live message received just after reconnecting hides the gap before it. [`Listener.java`](load-testing/custom-client/src/main/java/com/chatflow/client/Listener.java) is a working example.

## Counters

Adding 1 twice gives a wrong total, and Kafka can deliver a message twice. So Redis stores, next to the counters, how far each partition has been counted. A [Lua script](message-processor/src/main/java/com/chatflow/processor/Counters.java) checks that position, adds to the counters and moves the position, all in one step.

- **Kafka delivers again:** the position does not match, so nothing is added and the consumer continues from the position in Redis.
- **Two consumers think they own a partition:** only the first one's script matches.
- **Redis crashes and loses its last second of writes:** the position goes back by the same amount as the counters, so that second is counted again.
- **Redis loses everything:** counting starts again from the oldest message Kafka still has. Kafka keeps 7 days, so older messages would be missing from the counters. They could be recounted from Cassandra; nothing does that yet.

## Storage

Cassandra has no joins, so there is one table per question ([schema](message-processor/src/main/resources/schema.cql)):

| Table | Partition | Answers |
|---|---|---|
| `messages_by_room` | room and day | A room's messages, newest first |
| `messages_by_user` | user and month | A user's messages, newest first |
| `room_days` | room | Which days a room has messages on |

- **Pages** continue from the last message's time and ID. Using the time alone, as v1 did, skips messages that share a millisecond with the end of a page.
- **User history** goes back 24 months, one query per month.
- **Writes are confirmed only once on disk** (`commitlog_sync=group`). With Cassandra's default, killing it lost 58 of 24,000 confirmed messages.

## Three nodes

With [`compose.cluster.yml`](compose.cluster.yml), Kafka and Cassandra each keep three copies of everything and need two to agree. [`chaos.sh`](load-testing/chaos.sh) breaks each part in turn.

- **One node down:** nothing is refused. When a Kafka broker dies, its partitions wait 3 to 7 seconds for a new leader, and so do their messages.
- **Two Kafka brokers down:** the gateway refuses messages, because one copy is not enough to promise anything. In 5 of 10 tests, some of the first messages after the brokers returned were slow (half took over 3 seconds) and up to 657 of 10,000 were refused. Kafka's producer numbers its batches to avoid storing one twice, and sometimes keeps counting from batches that were never stored. It starts over after 10 seconds. Known, and not worked around.
- **Two Cassandra nodes down:** messages are still accepted. They wait in Kafka until `history` can store them.

Testing this turned up delays and failures that one copy of everything had hidden:

| What happened | Why | Now |
|---|---|---|
| Live messages up to 18 seconds late after Redis was killed | Java remembers for 10 seconds that a name was not found, and `fanout` waited up to 8 more to retry | It forgets after 1 second and retries within 2. About 1.5 seconds late at most |
| About 1,000 of 10,000 messages refused after one Kafka broker died | The gateway waited 10 seconds for the dead broker before asking the others who had taken over | It gives up after 1 to 2 seconds. None refused |
| Kafka unusable for over 5 minutes after two brokers restarted together | Docker gave each the other's address. The third stayed connected to the wrong one | Every node has a fixed address |
| `history` running but storing nothing | It started before every Cassandra node had its tables, and crashed. The driver's threads kept the process alive, so Docker did not restart it | It waits for the tables, and a failed start ends the process |
| Clients catching up could get 503 after two Kafka brokers had been down | Kafka refused `history`'s last progress report, and it only reported again after the next message. Until then the API believed messages were missing | It reports again by itself |

## Moving from v1 without stopping it

```
 v1 MySQL ──▶ Debezium ──▶ Kafka, v1.chatflow.messages ──▶ migrate ──▶ Cassandra
     └───────────────────────────── check ────────────────────────────────┘
```

[Debezium](https://debezium.io) copies the rows MySQL already has, then follows its change log, so v1 keeps taking messages and its code does not change. `migrate` turns each row into a v2 message and stores it with the same code as `history`. [`compose.migrate.yml`](compose.migrate.yml) runs both.

- **Old messages have their own topic.** On `chat.events` they would be sent to everyone online as if they were new.
- **Crashes repeat work, they lose none.** If Debezium dies while copying the existing rows, it copies them all again. A message's key in Cassandra comes from its row, so the second copy changes nothing. For a table that takes hours to copy, Debezium's incremental snapshots can resume instead.
- **`check` does not trust the copy.** It reads MySQL itself and compares the number of messages and a checksum of their contents with both Cassandra tables, per room and day and per user and month. It works while v1 is running: it compares everything stored before it started, and allows a minute for the last rows to arrive.
- **Copied messages are marked** with `clientMessageId` `v1-<messageId>`. That is how the check tells them from messages sent to v2 in the meantime.

What to know before using it:

- MySQL refuses writes for a moment while Debezium notes where to start (0.1 to 1.4 seconds in my tests). v1 holds messages in memory meanwhile.
- v1's times carry no time zone. They are read as UTC, which is right only if v1 ran in UTC.
- The counters do not include v1's messages. After a crash Debezium writes the same row to Kafka again at a new position, so the position cannot show that it was already counted. They could be counted from Cassandra once the check passes.
- While both versions run, people on v1 and people on v2 do not see each other's messages live.
- Messages v1 lost, or cut off at a quote, are not in MySQL, so they cannot be brought back.

## API

| Request | Answer |
|---|---|
| `GET /rooms/{id}/messages?limit=&page=` | Newest first |
| `GET /rooms/{id}/messages?since=&limit=&page=` | Oldest first, everything since a time in epoch ms |
| `GET /users/{id}/messages?limit=&page=` | Newest first |
| `GET /stats/top?by=rooms\|users&limit=` | Busiest rooms or users |
| `GET /health` | 200 when Cassandra and Redis answer |

`next` in a reply is the `page` value for the following page. `limit` is 50 unless given, and at most 500.
