# Why Cassandra over partitioned Postgres

**Decision:** messages are stored in Cassandra, in one table per question the app asks.

## What the database has to do

1. Take a steady stream of inserts. Messages are never changed.
2. Answer two questions: the latest messages in a room, and everything a user said.
3. Keep accepting writes when a server dies, without anyone stepping in.
4. Ignore a message it already has, because Kafka can deliver one twice.

## How the two compare

| | Cassandra | Postgres, partitioned by time |
|---|---|---|
| A server dies | The other two carry on: every node takes writes | One primary takes all writes. A replica has to be promoted, which needs an extra tool or a managed service |
| More writes than one server can take | Add nodes | A larger server, or splitting the data by hand or with an extension |
| The same message twice | Same key, so it overwrites itself | `INSERT ... ON CONFLICT DO NOTHING`. The unique key must include the partition column |
| The two questions | One table for each, so every message is written twice | One table with two indexes |
| A question nobody planned for | A new table, filled from the old one | A query, perhaps an index |
| Correcting or joining data | Poor | What it is for |
| Dropping old messages | An expiry time per row | Drop a partition, which is instant |

The third requirement decided it. The access pattern also fits: two known questions, both "newest first within one key".

## What it cost

- **Every message is stored twice**, once by room and once by user.
- **Lower throughput on one machine.** v2 stored about 11,000 messages/s on a laptop, against 18,400 for v1 with MySQL. v2 also waits for the disk and writes twice, so this is not Cassandra against MySQL alone.
- **A dangerous default.** Cassandra confirms a write before it is on disk. Killing the only node lost 58 of 24,000 confirmed messages until I changed that.
- **No totals.** Counting messages per room means reading them all, so the counters live in Redis.

## What the tests showed

- Any one of three nodes killed, or down for 75 seconds: 20 runs, nothing lost and nothing the clients noticed.
- Two of three down: messages waited in Kafka and were all stored afterwards.
- Rewriting messages after a crash made no duplicates in any run.

I did not build or measure a Postgres version.

## When I would choose Postgres

At the size of most chat apps. One Postgres server is easier to run and answers new questions without new tables, and because Kafka holds the messages, a few minutes of failover would delay storage without losing anything. Cassandra earns its place when writes outgrow one server, or when no failover pause is acceptable.
