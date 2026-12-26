#!/usr/bin/env bash
# Kills each part of the 3-node stack in turn while messages flow, and checks after every kill that
# each acknowledged message was stored once, counted once and delivered. Goes on after a failure;
# exits with an error at the end if there was one. Appends to results/v2-cluster-ledger.jsonl.
#
#   ./chaos.sh [repeats] [msgs-per-sec] [seconds] [fault...]
#
# Without faults it runs them all. For what a fault can be, see ledger-run.sh.
#
# The test runs in a container beside the stack, so this also works on another machine:
#   DOCKER_HOST=ssh://user@host ./chaos.sh
# Starts the stack if needed and leaves it running. Stop it with:
#   docker compose -f compose.yml -f compose.cluster.yml down -v
set -euo pipefail
cd "$(dirname "$0")/.."

repeats="${1:-3}" rate="${2:-1000}" seconds="${3:-10}"
faults=("${@:4}")
if [ ${#faults[@]} = 0 ]; then
    faults=(none
        kill-gateway kill-gateway2 kill-history kill-fanout kill-analytics kill-api kill-redis
        kill-kafka kill-kafka2 kill-kafka3 kill-cassandra kill-cassandra2 kill-cassandra3
        pause-kafka2 pause-cassandra2 # one node gone for 75 s
        kill-kafka2+kafka3 kill-cassandra2+cassandra3 # one more than the stack is built to lose
        pause-kafka2+kafka3 pause-cassandra2+cassandra3)
fi

# Everything runs from this image, on the machine that has the stack. Compose opens many connections
# at once, and an SSH server refuses some of them.
docker build -q -t chatflow-ledger -f load-testing/Dockerfile . >/dev/null
in_stack=(-v /var/run/docker.sock:/var/run/docker.sock -e COMPOSE_FILE=compose.yml:compose.cluster.yml chatflow-ledger)
docker run --rm -w /repo "${in_stack[@]}" docker compose --progress quiet up -d --build --wait

mkdir -p load-testing/results
failed=()
for ((i = 1; i <= repeats; i++)); do
    for fault in "${faults[@]}"; do
        echo "== $fault ($i/$repeats)"
        docker run --rm --network chatflow_default -e GATEWAY=gateway:8080 -e GATEWAY2=gateway2:8080 -e API=api:9091 \
            "${in_stack[@]}" ./ledger-run.sh v2 "$fault" "$rate" "$seconds" |
            { grep '^{"version"' || true; } | tee -a load-testing/results/v2-cluster-ledger.jsonl || failed+=("$fault")
    done
done
if [ ${#failed[@]} -gt 0 ]; then echo "FAILED: ${failed[*]}" >&2; exit 1; fi
echo "all ${#faults[@]} faults passed, $repeats times each"
