#!/usr/bin/env bash
# Runs v1 and v2 on the same machine at rising message rates and records how fast messages reach the
# database, how long a confirmation takes, and what each uses. Nothing is broken on purpose.
# v2 runs twice: with one of everything, and as the 3-node stack. Run it on an otherwise idle machine.
# Appends to results/benchmark.jsonl.
#
#   ./benchmark.sh [repeats] [seconds] [rate...]
#   STACKS=v1 ./benchmark.sh ...                        only some of: v1 v2 v2-cluster
#   DOCKER_HOST=ssh://user@host ./benchmark.sh          on another machine
#
# Starts each stack empty and removes it and its data afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."

repeats="${1:-3}" seconds="${2:-15}"
rates=("${@:3}")
if [ ${#rates[@]} = 0 ]; then rates=(1000 5000 10000 20000); fi

docker build -q -t chatflow-ledger -f load-testing/Dockerfile . >/dev/null
mkdir -p load-testing/results

# Removes whatever is running from either version, so that no stack is measured beside another.
# The cluster files name every v2 container, including those a single-node v2 doesn't have.
clear_all() {
    local old
    for old in compose.v1.yml compose.yml:compose.cluster.yml; do
        docker run --rm -w /repo -v /var/run/docker.sock:/var/run/docker.sock -e "COMPOSE_FILE=$old" \
            chatflow-ledger docker compose --progress quiet down -v
    done
}

for stack in ${STACKS:-v1 v2 v2-cluster}; do
    case "$stack" in
    v1) files=compose.v1.yml network=chatflow-v1_default addresses=(-e GATEWAY=gateway:8080 -e METRICS=processor:9091) ;;
    v2) files=compose.yml network=chatflow_default addresses=(-e GATEWAY=gateway:8080 -e GATEWAY2=gateway2:8080 -e API=api:9091) ;;
    v2-cluster) files=compose.yml:compose.cluster.yml network=chatflow_default addresses=(-e GATEWAY=gateway:8080 -e GATEWAY2=gateway2:8080 -e API=api:9091) ;;
    *) echo "no such stack: $stack" >&2; exit 2 ;;
    esac
    in_stack=(-v /var/run/docker.sock:/var/run/docker.sock -e "COMPOSE_FILE=$files" chatflow-ledger)
    compose() { docker run --rm -w /repo "${in_stack[@]}" docker compose --progress quiet "$@"; }
    clear_all
    compose up -d --build --wait
    for ((i = 0; i <= repeats; i++)); do
        for rate in "${rates[@]}"; do
            # The first round only warms the services up: Java is slow until it has compiled the busy code.
            if [ "$i" = 0 ]; then into=/dev/null; else into=load-testing/results/benchmark.jsonl; fi
            echo "== $stack at $rate/s ($i/$repeats)"
            { docker run --rm --network "$network" "${addresses[@]}" "${in_stack[@]}" \
                ./ledger-run.sh "${stack%-cluster}" none "$rate" "$seconds" || echo "run failed" >&2; } |
                { grep '^{"version"' || true; } | sed "s/^{/{\"stack\": \"$stack\", /" | tee -a "$into"
        done
    done
done
clear_all
