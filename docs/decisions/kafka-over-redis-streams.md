# Why Kafka over Redis Streams

**Decision:** messages are saved to Kafka before the sender is told "success". Redis is used only for what can be lost or rebuilt: live delivery and counters.

## What the queue has to do

1. Still have a message after the server that confirmed it dies.
2. Hold a backlog while the database is down.
3. Feed three independent readers: storage, live delivery and counting.

## How the two compare

| | Kafka | Redis Streams |
|---|---|---|
| What "saved" means | With `acks=all` and `min.insync.replicas=2`, two of three brokers have the message before it is confirmed | Redis copies to replicas after it confirms. `WAIT` makes a client wait for them, but [its documentation](https://redis.io/docs/latest/commands/wait/) says a failover can still lose confirmed writes |
| Where a backlog lives | On disk. ChatFlow keeps 7 days | In memory, so it is limited by memory. Trimming a stream to save memory can remove entries nobody has read |
| Independent readers | Consumer groups, each with its own position | The same idea, also called consumer groups. It also tracks each unconfirmed entry, which Kafka's consumer groups do not |
| Order within a room | By partition: the same room always goes to the same one | By stream, for example one per room |
| Reading again from an earlier point | Move the group's position back | Possible while the entries are still there |
| Running it | Three servers, more memory, more settings to get right | One small server that this project needs anyway |

Redis Streams does the third job as well as Kafka does. The first two decided it.

## What it cost

- **Memory.** v2 uses 2.2 GB with one copy of everything and 4.9 GB with three. The three brokers alone are allowed 1.5 GB, against 64 MB for Redis.
- **A harder failover.** With one broker gone, some messages take 3 to 7 seconds to be confirmed. I had to shorten several timeouts to get there; before that it took up to 9 seconds, and messages were refused.
- **A limit I have not solved.** After two of three brokers go down, the first messages can be slow or refused for about 10 seconds ([details](../../ARCHITECTURE.md#three-nodes)).

## What the tests showed

- Killing one broker, or stopping it for 75 seconds: 21 runs, no confirmed message lost.
- Two of three brokers down: the gateway refuses messages with an error instead of confirming what it might lose.
- Cassandra down for 75 seconds: the messages waited in Kafka and were all stored afterwards.

I did not build or measure a Redis Streams version, so this says nothing about which is faster.

## When I would choose Redis Streams

If losing the last second of messages in a crash were acceptable, or if the backlog were certain to fit in memory. It is one server fewer to run, and simpler.
