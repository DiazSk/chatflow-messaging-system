#!/usr/bin/env bash
# Tests the servers-only version of this Terraform on real AWS: sends messages through the load balancer
# from this machine, breaks something halfway, and checks that every acknowledged message was stored once,
# counted once and delivered. Appends to load-testing/results/aws.jsonl.
#
#   ./infra/aws-test.sh install                      after "terraform apply": copy the jars, wait until it answers
#   ./infra/aws-test.sh firewall                     nothing but the load balancer and SSH may answer
#   ./infra/aws-test.sh run <fault> [rate] [seconds]
#
# Faults:
#   none           nothing breaks
#   crash-data     kill -9 on one Kafka and one Cassandra; systemd restarts them
#   crash-services kill -9 on one gateway and on history; systemd restarts them
#   lose-servers   one Kafka and one Cassandra server stopped, in the same zone; started again afterwards.
#                  AWS lets them shut down cleanly
#   cut-power      the same two, switched off at once without shutting down
#
# Needs the jars ("mvn package -DskipTests"), Java 21, the AWS CLI and SSH_KEY, the private half of
# ssh_public_key. It never creates or destroys anything: run "terraform destroy" when you are done.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${SSH_KEY:?}"
known="$(mktemp)"
lost=""
trap '[ -z "$lost" ] || bring_back; rm -f "$known"' EXIT

servers="$(terraform -chdir=infra output -json servers)"
get() { python3 -I -c 'import json, sys; print(json.loads(sys.argv[1])[sys.argv[2]][sys.argv[3]])' "$servers" "chatflow-$1" "$2"; }
on() { # <server> <command...>
    ssh -i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new \
        -o UserKnownHostsFile="$known" -o LogLevel=ERROR "ec2-user@$(get "$1" ip)" "${@:2}"
}
wait_for() { # <what> <seconds> <command...>
    local start=$SECONDS
    until "${@:3}" >/dev/null 2>&1; do
        if [ $((SECONDS - start)) -gt "$2" ]; then echo "$1: not after $2 s" >&2; exit 1; fi
        sleep 2
    done
    echo "$1 after $((SECONDS - start)) s" >&2
}
opens() { python3 -I -c 'import socket, sys; socket.create_connection((sys.argv[1], int(sys.argv[2])), 4)' "$1" "$2" 2>/dev/null; }

api="$(terraform -chdir=infra output -raw api)"
chat="$(terraform -chdir=infra output -raw chat)"
healthy() { curl -fsS -m 5 "$api/health"; }
cassandra_up() { [ "$(on cassandra-1 /opt/app/bin/nodetool status | grep -c '^UN')" = 3 ]; }
kafka_in_sync() {
    local behind
    behind="$(on kafka-1 '/opt/app/bin/kafka-topics.sh --bootstrap-server $(hostname -I | cut -d" " -f1):9092 --describe --under-replicated-partitions')"
    [ -z "$behind" ]
}
consumers_done() { # nothing is waiting in Kafka; a consumer only reports a message as read once it is stored
    on kafka-1 '/opt/app/bin/kafka-consumer-groups.sh --bootstrap-server $(hostname -I | cut -d" " -f1):9092 --describe --all-groups' |
        awk '$2 == "chat.events" { n++; if ($6 != 0) behind = 1 } END { exit !n || behind }'
}

install() {
    for app in app-1 app-2; do
        wait_for "$app has finished its first boot" 400 on "$app" cloud-init status --wait
        for jar in gateway:gateway-server processor:message-processor; do
            on "$app" "cat > /tmp/jar && sudo install -o app -m 644 /tmp/jar /opt/app/${jar%%:*}.jar && rm /tmp/jar" \
                < "${jar##*:}/target/${jar##*:}-1.0-SNAPSHOT.jar"
        done &
    done
    wait
    wait_for "All three Cassandra servers have joined" 600 cassandra_up
    wait_for "The read API answers" 300 healthy
    wait_for "Every Kafka copy is in sync" 120 kafka_in_sync
}

firewall() {
    local failed=0 lb="${api#http://}"
    lb="${lb%:*}"
    check() { # <open|closed> <what> <host> <port>
        local is=closed
        if opens "$3" "$4"; then is=open; fi
        echo "$2 $4: $is"
        [ "$is" = "$1" ] || { echo "  should be $1" >&2; failed=1; }
    }
    for port in 9092 9093; do check closed kafka-1 "$(get kafka-1 ip)" $port; done
    for port in 9042 7000 7199; do check closed cassandra-1 "$(get cassandra-1 ip)" $port; done
    check closed redis "$(get redis ip)" 6379
    for port in 8080 8081 9091; do check closed app-1 "$(get app-1 ip)" $port; done
    for port in 8080 9091; do check open "load balancer" "$lb" $port; done
    # The Redis server's public address is not in allowed_cidrs, so it plays a stranger.
    for port in 8080 9091; do
        if on redis "timeout 5 bash -c 'exec 3<>/dev/tcp/$lb/$port'" 2>/dev/null; then
            echo "load balancer $port answers a stranger" >&2; failed=1
        else echo "load balancer $port, from an address that is not allowed: closed"; fi
    done
    return $failed
}

break_it() {
    case "$1" in
        none) ;;
        crash-data)
            on kafka-2 sudo systemctl kill -s KILL app &
            on cassandra-2 sudo systemctl kill -s KILL app
            wait $! ;; # a bare "wait" would also wait for the client
        crash-services) on app-1 sudo systemctl kill -s KILL chatflow@gateway chatflow@history ;;
        lose-servers)
            lost=1
            aws ec2 stop-instances --instance-ids "$(get kafka-3 id)" "$(get cassandra-3 id)" >/dev/null ;;
        cut-power)
            lost=1
            for s in kafka-3 cassandra-3; do # in the background, or ssh would wait for a server that is gone
                on "$s" "sudo sh -c '(sleep 1; echo o > /proc/sysrq-trigger) >/dev/null 2>&1 &'"
            done ;;
        *) echo "unknown fault $1" >&2; exit 1 ;;
    esac
}

bring_back() { # also when the run failed
    lost=""
    local ids=("$(get kafka-3 id)" "$(get cassandra-3 id)")
    aws ec2 stop-instances --instance-ids "${ids[@]}" >/dev/null # does nothing to a stopped one
    aws ec2 wait instance-stopped --instance-ids "${ids[@]}"
    aws ec2 start-instances --instance-ids "${ids[@]}" >/dev/null
    aws ec2 wait instance-running --instance-ids "${ids[@]}"
    terraform -chdir=infra apply -refresh-only -auto-approve >/dev/null # they have new public addresses
}

run() {
    local fault="$1" rate="${2:-500}" seconds="${3:-40}" out client
    out="$(mktemp -d)"
    java -jar load-testing/custom-client/target/chatflow-client-1.0-SNAPSHOT.jar \
        "${chat%room1}" "$rate" "$seconds" "$out" "${chat%room1}" "$api" >"$out/log" 2>&1 &
    client=$!
    sleep $((seconds / 2 + 2))
    break_it "$fault"
    wait $client || { tail "$out/log" >&2; exit 1; }
    wait_for "Every message is through" 180 consumers_done
    # Also after losing a server: the two that are left must have everything.
    on cassandra-1 "/opt/app/bin/cqlsh --request-timeout=60 \$(hostname -I | cut -d' ' -f1) \
        -e 'CONSISTENCY QUORUM; PAGING 5000; SELECT message FROM chat.messages_by_room'" > "$out/stored"
    curl -fsS -m 20 "$api/stats/top?by=rooms&limit=100" > "$out/counts"
    python3 -I - "$out" "$fault" <<'PY'
import json, re, sys, time
read = lambda name: open(f"{sys.argv[1]}/{name}").read()
client, acked = json.loads(read("client.json")), set(read("acked.txt").split())
# Earlier runs are still in the database. Counters are per room, so they are compared over all runs.
everything = re.findall(r"^\s*([a-z0-9]+-\d+)\s*$", read("stored"), re.M)
run = next(iter(acked)).split("-")[0] + "-" if acked else None
stored = [m for m in everything if run and m.startswith(run)]
result = dict(at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), fault=sys.argv[2], **client)
result.pop("startedAtMs")
result.update(stored=len(stored), lost=len(acked - set(stored)), duplicatesStored=len(stored) - len(set(stored)),
              storedAllRuns=len(everything), countedAllRuns=sum(r["messages"] for r in json.loads(read("counts"))["rooms"]))
print(json.dumps(result))
open("load-testing/results/aws.jsonl", "a").write(json.dumps(result) + "\n")
if not acked or result["lost"] or result["duplicatesStored"] or result["notDelivered"] or result["countedAllRuns"] != len(everything):
    sys.exit("FAILED")
PY
    rm -r "$out"
    case "$fault" in
        crash-data) for s in kafka-2 cassandra-2; do echo "$s restarts by systemd: $(on "$s" systemctl show -P NRestarts app)" >&2; done ;;
        crash-services) echo "restarts by systemd: $(on app-1 systemctl show -P NRestarts chatflow@gateway chatflow@history | xargs)" >&2 ;;
        lose-servers | cut-power) bring_back ;;
    esac
    wait_for "All three Cassandra servers are up" 400 cassandra_up
    wait_for "Every Kafka copy is in sync" 400 kafka_in_sync
}

case "${1:-}" in
    install | firewall) "$1" ;;
    run) run "${@:2}" ;;
    *) sed -n '2,/^set/p' "$0" | grep '^#'; exit 1 ;;
esac
