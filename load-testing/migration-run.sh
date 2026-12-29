#!/usr/bin/env bash
# Can v1's messages move to v2 while v1 keeps taking new ones, and while the tools that move them crash?
# Fills v1, keeps sending to it, starts the migration, and kills:
#   Debezium while it copies the existing rows, migrate, Debezium while it follows new rows, and Kafka.
# Then v1's MySQL and v2's Cassandra must hold the same messages. Last, it changes a row in MySQL while
# Debezium is down, to prove the check notices, and starts Debezium, to prove the change follows.
# Appends one JSON line to results/migration.jsonl and exits with an error if any of this fails.
#
#   ./migration-run.sh [existing-messages] [live-msgs-per-sec]
#
# Needs the client jar (mvn -f load-testing/custom-client package), and ports 18080 and 19091 free. It runs its
# own copies of both stacks and deletes them afterwards, so it needs about 4 GB of memory for Docker.
set -euo pipefail
cd "$(dirname "$0")/.."

existing="${1:-100000}"
rate="${2:-500}"
fill_rate=10000

export V1_NETWORK=chatflow-migration-v1_default
v1() { docker compose -p chatflow-migration-v1 -f compose.v1.yml "$@"; }
v2() { docker compose -p chatflow-migration -f compose.yml -f compose.migrate.yml "$@"; }
sql() { v1 exec -T -e MYSQL_PWD=chatflow-local mysql mysql -uchatflow -N chatflow -e "$1"; }
client() { exec java -jar load-testing/custom-client/target/chatflow-client-1.0-SNAPSHOT.jar ws://localhost:18080/chat/ "$1" "$2" "$3"; }
kill9() { say "killing $1"; v2 kill -s KILL "$1" >/dev/null 2>&1; }
start() { v2 up -d --no-build --no-deps --wait "$1" >/dev/null 2>&1; }
check() { CHECK_SECONDS="$1" v2 run --rm -T check 2>/dev/null; }
say() { echo "$(date +%T) $*" >&2; }
fail() { say "FAILED: $*"; v2 logs --tail 30 debezium migrate >&2; exit 1; }
# Records Debezium has written so far: one per change, and more if it had to start again.
records() {
    v2 exec -T -e KAFKA_HEAP_OPTS=-Xmx64m kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 \
        --topic v1.chatflow.messages 2>/dev/null | awk -F: '{ n += $3 } END { print n + 0 }'
}
wait_for_log() { # service, text
    local deadline=$((SECONDS + 90))
    until [[ "$(v2 logs --since "$started" "$1" 2>/dev/null)" == *"$2"* ]]; do
        [ "$SECONDS" -lt "$deadline" ] || fail "$1 never logged '$2'"
        sleep 0.2
    done
}

out="$(mktemp -d)"
mkdir "$out/fill" "$out/live"
clean() { v2 down -v --timeout 1 >/dev/null 2>&1 || true; v1 down -v --timeout 1 >/dev/null 2>&1 || true; }
trap 'kill "${client:-}" 2>/dev/null || true; clean; rm -rf "$out"' EXIT
clean

say "starting v1, then v2's Kafka and Cassandra"
v1 up -d --build --quiet-build --wait >/dev/null 2>&1 || fail "v1 did not start"
v2 build -q migrate >/dev/null
# Now, not later: a slow download would use up the time v1 keeps receiving messages.
v2 pull -q debezium >/dev/null 2>&1 || fail "could not download Debezium"
v2 up -d --no-build --wait kafka cassandra >/dev/null 2>&1

say "filling v1 with $existing messages"
(client "$fill_rate" $((existing / fill_rate)) "$out/fill") >/dev/null 2>&1
last=-1
until now="$(sql 'SELECT COUNT(*) FROM messages')" && [ "$now" = "$last" ]; do last="$now"; sleep 2; done
existing="$now"

say "v1 holds $existing messages; sending it $rate more a second until the last crash is over"
client "$rate" 300 "$out/live" >/dev/null 2>&1 &
client=$!

started="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
v2 up -d --no-build migrate debezium >/dev/null 2>&1
wait_for_log debezium "Exporting data from table"
sleep 3
kill9 debezium
copied="$(records)"
say "it had copied $copied of $existing"
[ "$copied" -gt 0 ] && [ "$copied" -lt "$existing" ] || fail "that was not in the middle of the copy"

started="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
copying=$SECONDS
start debezium
wait_for_log debezium "Snapshot ended with SnapshotResult [status=COMPLETED"
say "copied everything $((SECONDS - copying)) s after the restart"

for service in migrate debezium kafka; do
    kill9 "$service"
    sleep 2
    start "$service"
    sleep 3
done
kill "$client" 2>/dev/null || fail "v1 stopped receiving messages before the last crash"
wait "$client" 2>/dev/null || true
say "stopped sending"

check 120 | tee "$out/check" >&2 || fail "the two databases differ"
messages="$(sql 'SELECT COUNT(*) FROM messages')"
[ "$messages" -gt "$existing" ] || fail "v1 stored nothing during the migration"
written="$(records)"

kill9 debezium
say "changing one row in MySQL"
sql "UPDATE messages SET message = CONCAT(message, ' (edited)') LIMIT 1"
if check 1 >&2; then fail "the check did not notice a changed row"; fi
start debezium
check 60 >&2 || fail "the change did not reach Cassandra"

mkdir -p load-testing/results
printf '{"at": "%s", "existing": %d, "copiedWhenKilled": %d, "sentDuringMigration": %d, "messages": %d, "recordsFromDebezium": %d, "match": true, "changedRowNoticed": true}\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$existing" "$copied" $((messages - existing)) "$messages" "$written" |
    tee -a load-testing/results/migration.jsonl
