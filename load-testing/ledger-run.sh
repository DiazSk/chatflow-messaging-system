#!/usr/bin/env bash
# Does an acknowledged message survive a failure? Sends numbered messages at a fixed rate, breaks
# something halfway through, waits for the pipeline to settle, then compares the acknowledged IDs
# with what is in the database. Appends one JSON line to results/<version>-ledger.jsonl.
# For v2 it also listens on a second gateway and compares the room counters with the rows stored. It
# exits with an error if anything acknowledged was lost, stored twice, miscounted or never delivered,
# or if a client was left without an answer while its gateway was up.
#
#   ./ledger-run.sh <v1|v2> <fault> [msgs-per-sec] [seconds]
#
# Faults:
#   none             control run
#   kill-<service>   SIGKILL it, start it again at once
#   pause-<service>  SIGKILL it, start it again after 75 s, as in a slow deploy
#
# Services: v1 has processor, rabbitmq, mysql, gateway. v2 has gateway (sending),
# gateway2 (listening), kafka, cassandra, redis, history, fanout, analytics, api.
#
# Needs that version running (compose.v1.yml or compose.yml) and the client jar
# (mvn -f load-testing/custom-client package). Empties the message tables of the test stack.
set -euo pipefail
cd "$(dirname "$0")/.."

usage="usage: ledger-run.sh <v1|v2> <none|kill-SERVICE|pause-SERVICE> [rate] [seconds]"
version="${1:?$usage}"
fault="${2:?$usage}"
rate="${3:-2000}"
seconds="${4:-20}"
action="${fault%%-*}"
service="${fault#*-}"

start() { dc up -d --no-build --no-deps --wait "$1" >/dev/null 2>&1; }
kill9() { dc kill -s KILL "$1" >/dev/null 2>&1; }

case "$version" in
v1)
    url=ws://localhost:18080/chat/
    listen=()
    cpus="${MYSQL_CPUS:-$(docker info -f '{{.NCPU}}')}" # lower it to make the database slower than the traffic
    dc() { docker compose -f compose.v1.yml "$@"; }
    sql() { dc exec -T -e MYSQL_PWD=chatflow-local mysql mysql -uchatflow -N chatflow -e "$1"; }

    # Fresh processor and empty queues, so nothing from an earlier run is counted.
    # Killed, not stopped: v1's idle writer threads make a normal stop wait for its full 60 s timeout.
    reset() {
        kill9 processor || true
        dc exec -T rabbitmq rabbitmqctl -q eval '[rabbit_amqqueue:purge(Q) || Q <- rabbit_amqqueue:list()].' >/dev/null
        sql "TRUNCATE messages; TRUNCATE dead_letter_messages"
        docker update --cpus "$cpus" chatflow-v1-mysql-1 >/dev/null
        start processor
        sleep 3
    }
    # What a crash right now would put at risk: messages held only in the processor's memory.
    context() {
        curl -s -m 5 http://localhost:19091/api/metrics | python3 -I -c '
import json, sys
print(json.dumps({"mysqlCpus": float(sys.argv[1]), "bufferedAtFault": json.load(sys.stdin)["buffer"]["currentDepth"]}))' "$cpus" || echo '{}'
    }
    # Settled = the row count has not moved for 12 s (longer than v1's 5 s reconnect interval).
    settle() {
        local last=-1 still=0 now
        while [ "$still" -lt 6 ]; do
            now="$(sql 'SELECT (SELECT COUNT(*) FROM messages) + (SELECT COUNT(*) FROM dead_letter_messages)')"
            if [ "$now" = "$last" ]; then still=$((still + 1)); else still=0; last="$now"; fi
            sleep 2
        done
    }
    stored() { sql "SELECT SUBSTRING_INDEX(message, ' ', 1) FROM messages"; }
    dead() { sql "SELECT SUBSTRING_INDEX(JSON_UNQUOTE(JSON_EXTRACT(message_json, '\$.message')), ' ', 1) FROM dead_letter_messages"; }
    ;;
v2)
    url=ws://localhost:8080/chat/
    listen=(ws://localhost:8084/chat/ http://localhost:9091)
    dc() { docker compose -f compose.yml "$@"; }
    kafka_tool() { dc exec -T -e KAFKA_HEAP_OPTS=-Xmx64m kafka "/opt/kafka/bin/$1" --bootstrap-server localhost:9092 "${@:2}"; }

    # Retried because the history consumer creates the tables when it first starts.
    reset() {
        local deadline=$((SECONDS + 60))
        until dc exec -T cassandra cqlsh -e "TRUNCATE chat.messages_by_room; TRUNCATE chat.messages_by_user" 2>"$out/reset.err"; do
            if [ "$SECONDS" -gt "$deadline" ]; then cat "$out/reset.err" >&2; exit 1; fi
            sleep 1
        done
        settle
        counted > "$out/counted.before"
    }
    context() { echo '{}'; }
    counted() { dc exec -T redis redis-cli zrange stats:rooms 0 -1 withscores | awk 'NR % 2 == 0 { n += $1 } END { print n + 0 }'; }
    # Settled = every consumer has marked every message in Kafka as done.
    settle() {
        local deadline=$((SECONDS + 300)) lag
        while :; do
            lag="$(kafka_tool kafka-consumer-groups.sh --describe --group history --group fanout --group analytics 2>/dev/null |
                awk '$2 == "chat.events" { n++; lag += ($4 == "-") ? $5 : $6 } END { print (n == 36 ? lag : "unknown") }')"
            [ "$lag" = 0 ] && return
            if [ "$SECONDS" -gt "$deadline" ]; then echo "consumers did not catch up, lag: $lag" >&2; exit 1; fi
            sleep 1
        done
    }
    stored() { dc exec -T cassandra cqlsh --request-timeout=60 -e "PAGING OFF; SELECT message FROM chat.messages_by_room" | awk '$1 ~ /^[a-z0-9]+-[0-9]+$/ { print $1 }'; }
    dead() { :; }
    ;;
*) echo "$usage" >&2; exit 2 ;;
esac

case "$action" in
none) ;;
kill|pause) grep -qx "$service" <<<"$(dc config --services)" || { echo "$version has no service '$service'" >&2; exit 2; } ;;
*) echo "$usage" >&2; exit 2 ;;
esac

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
reset

java -jar load-testing/custom-client/target/chatflow-client-1.0-SNAPSHOT.jar \
    "$url" "$rate" "$seconds" "$out" ${listen[@]+"${listen[@]}"} &
client=$!
sleep $((seconds / 2 + 1))
context > "$out/context.json"

if [ "$action" != none ]; then
    kill9 "$service"
    if [ "$action" = pause ]; then sleep 75; fi
    start "$service"
fi
wait "$client"
settle
if [ "$version" = v2 ]; then counted > "$out/counted.after"; fi

export LC_ALL=C
stored | sort > "$out/stored.txt"
dead | sort > "$out/dlq.txt"
sort "$out/acked.txt" > "$out/acked.sorted"
comm -23 "$out/acked.sorted" "$out/stored.txt" > "$out/missing.txt"

mkdir -p load-testing/results
python3 -I - "$version" "$fault" "$out" <<'PY' | tee -a "load-testing/results/$version-ledger.jsonl" | tee "$out/result.json"
import json, sys, time
version, fault, out = sys.argv[1:]
lines = lambda name: open(f"{out}/{name}").read().split()
stored, missing, dlq = lines("stored.txt"), lines("missing.txt"), set(lines("dlq.txt"))
result = {"version": version, "fault": fault, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
result.update(json.load(open(f"{out}/context.json")))
result.update(json.load(open(f"{out}/client.json")))
result.update(
    stored=len(stored),
    duplicatesStored=len(stored) - len(set(stored)),
    ackedButNotInMessages=len(missing),
    ofWhichInDeadLetterTable=sum(i in dlq for i in missing),
    lost=sum(i not in dlq for i in missing),
)
if version == "v2":
    counted = [int(float(open(f"{out}/counted.{when}").read())) for when in ("before", "after")]
    result["counted"] = counted[1] - counted[0]
print(json.dumps(result))
PY

# v1 is expected to lose messages. v2 is not.
if [ "$version" = v2 ]; then
    python3 -I -c 'import json, sys
r = json.load(open(sys.argv[1]))
if r["acked"] == 0 or r["lost"] or r["duplicatesStored"]:
    sys.exit("FAILED: an acknowledged message was lost or stored twice")
if r["counted"] != r["stored"]:
    sys.exit("FAILED: %d messages counted, %d stored" % (r["counted"], r["stored"]))
if r["notDelivered"]:
    sys.exit("FAILED: %d acknowledged messages never reached the listener" % r["notDelivered"])
if r["noReply"] and not r["fault"].endswith("-gateway"):
    sys.exit("FAILED: %d messages got no answer" % r["noReply"])' "$out/result.json"
fi
