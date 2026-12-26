#!/usr/bin/env bash
# Does an acknowledged message survive a failure? Sends numbered messages at a fixed rate, breaks
# something halfway through, waits for the pipeline to settle, then compares the acknowledged IDs
# with what is in the database. Appends one JSON line to results/v1-ledger.jsonl.
#
#   ./ledger-run.sh <fault> [msgs-per-sec] [seconds]
#
# Faults:
#   none             control run
#   kill-processor   SIGKILL the processor, start it again at once
#   pause-processor  processor down for 75 s, as in a slow deploy
#   kill-broker      SIGKILL RabbitMQ, start it again at once
#
# Needs: docker compose -f compose.v1.yml up -d --build --wait, and the client jar
# (mvn -f load-testing/custom-client/pom.xml package). Empties the chatflow-v1 test tables.
set -euo pipefail
cd "$(dirname "$0")/.."

fault="${1:?usage: ledger-run.sh <none|kill-processor|pause-processor|kill-broker> [rate] [seconds]}"
rate="${2:-2000}"
seconds="${3:-20}"
cpus="${MYSQL_CPUS:-$(docker info -f '{{.NCPU}}')}" # lower it to make the database slower than the traffic
case "$fault" in none|kill-processor|pause-processor|kill-broker) ;; *) echo "unknown fault: $fault" >&2; exit 2 ;; esac

dc() { docker compose -f compose.v1.yml "$@"; }
sql() { dc exec -T -e MYSQL_PWD=chatflow-local mysql mysql -uchatflow -N chatflow -e "$1"; }
start() { dc up -d --no-build --no-deps --wait "$1" >/dev/null 2>&1; }

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT

# Fresh processor and empty queues, so nothing from an earlier run is counted.
# Killed, not stopped: v1's idle writer threads make a normal stop wait for its full 60 s timeout.
dc kill -s KILL processor >/dev/null 2>&1 || true
dc exec -T rabbitmq rabbitmqctl -q eval '[rabbit_amqqueue:purge(Q) || Q <- rabbit_amqqueue:list()].' >/dev/null
sql "TRUNCATE messages; TRUNCATE dead_letter_messages"
docker update --cpus "$cpus" chatflow-v1-mysql-1 >/dev/null
start processor
sleep 3

java -cp load-testing/custom-client/target/chatflow-client-1.0-SNAPSHOT.jar \
    com.chatflow.client.Ledger ws://localhost:18080/chat/ "$rate" "$seconds" "$out" &
client=$!
sleep $((seconds / 2 + 1))

# What a crash right now would put at risk: messages held only in the processor's memory.
buffered="$(curl -s -m 5 http://localhost:19091/api/metrics | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["buffer"]["currentDepth"])' || echo null)"

case "$fault" in
    kill-processor)  dc kill -s KILL processor >/dev/null 2>&1; start processor ;;
    pause-processor) dc kill -s KILL processor >/dev/null 2>&1; sleep 75; start processor ;;
    kill-broker)     dc kill -s KILL rabbitmq >/dev/null 2>&1; start rabbitmq ;;
esac
wait "$client"

# Settled = the row count has not moved for 12 s (longer than v1's 5 s reconnect interval).
last=-1; still=0
while [ "$still" -lt 6 ]; do
    now="$(sql 'SELECT (SELECT COUNT(*) FROM messages) + (SELECT COUNT(*) FROM dead_letter_messages)')"
    if [ "$now" = "$last" ]; then still=$((still + 1)); else still=0; last="$now"; fi
    sleep 2
done

export LC_ALL=C
ids="SUBSTRING_INDEX(message, ' ', 1)"
sql "SELECT $ids FROM messages" | sort > "$out/stored.txt"
sql "SELECT SUBSTRING_INDEX(JSON_UNQUOTE(JSON_EXTRACT(message_json, '\$.message')), ' ', 1) FROM dead_letter_messages" | sort > "$out/dlq.txt"
sort "$out/acked.txt" > "$out/acked.sorted"
comm -23 "$out/acked.sorted" "$out/stored.txt" > "$out/missing.txt"

mkdir -p load-testing/results
python3 -I - "$fault" "$out" "$buffered" "$cpus" <<'PY' | tee -a load-testing/results/v1-ledger.jsonl
import json, sys, time
fault, out, buffered, cpus = sys.argv[1:]
lines = lambda name: open(f"{out}/{name}").read().split()
stored, missing, dlq = lines("stored.txt"), lines("missing.txt"), set(lines("dlq.txt"))
result = {"version": "v1", "fault": fault, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
result.update(mysqlCpus=float(cpus), bufferedAtFault=json.loads(buffered))
result.update(json.load(open(f"{out}/client.json")))
result.update(
    stored=len(stored),
    duplicatesStored=len(stored) - len(set(stored)),
    ackedButNotInMessages=len(missing),
    ofWhichInDeadLetterTable=sum(i in dlq for i in missing),
    lost=sum(i not in dlq for i in missing),
)
print(json.dumps(result))
PY
