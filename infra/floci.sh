#!/usr/bin/env bash
# Tests this Terraform without an AWS account. Applies it to Floci, an AWS emulator that runs every
# server and service as a container, and sends messages through the load balancer. Halfway it kills a
# Kafka and a Cassandra server. Then it checks that every acknowledged message was stored once, counted
# once and delivered, and destroys everything. Appends to load-testing/results/infra.jsonl.
#
#   docker compose build && ./infra/floci.sh [msgs-per-sec] [seconds]
#
# KEEP=1 leaves it running, to look around; "./infra/floci.sh down" then removes it. Takes about 8 minutes
# and 6 GB of memory for Docker.
# What it cannot show: speed on AWS, as all "servers" share one machine; the security groups, which Floci
# only enforces in a mode without fixed addresses; and systemd, which its servers do not have.
set -euo pipefail
cd "$(dirname "$0")/.."

cleanup() {
    status=$?
    trap - EXIT
    if [ "$status" != 0 ]; then
        docker ps -a --filter name=floci-aws --format '{{.Names}} {{.Status}}' >&2
        docker logs --tail 40 floci >&2 || true
        for ip in 10.77.0.11 10.77.0.21; do on_server "$ip" tail -n 15 /var/log/app.log /var/log/cloud-init-output.log >&2 || true; done
    fi
    if [ -z "${KEEP:-}" ]; then
        tf destroy -auto-approve >/dev/null || status=1
        # Whatever is left, for example after an interrupted run, is on Floci's network or the VPC's.
        for net in $(network) floci; do
            docker ps -aq --filter "network=$net" | xargs docker rm -fv >/dev/null 2>&1 || true
            docker network rm "$net" >/dev/null || status=1
        done
        docker volume rm -f floci-aws-ecr-registry-data >/dev/null || status=1
    fi
    exit "$status"
}
tf() { docker exec -w /infra floci-terraform terraform "$@" -no-color; }
network() { docker network ls --format '{{.Name}}' | grep '^floci-aws-vpc' || true; }
# server <private address>: the container that plays this server
server() {
    docker network inspect "$(network)" -f '{{range .Containers}}{{println .Name .IPv4Address}}{{end}}' |
        awk -v ip="$1" 'index($2, ip "/") == 1 { print $1 }'
}
on_server() { docker exec "$(server "$1")" "${@:2}"; }
wait_for() { # <what> <seconds> <command...>
    local deadline=$((SECONDS + $2))
    until "${@:3}" >/dev/null 2>&1; do
        if [ "$SECONDS" -gt "$deadline" ]; then echo "$1: not after $2 s" >&2; exit 1; fi
        sleep 2
    done
    echo "$1 after $SECONDS s"
}

trap cleanup EXIT
if [ "${1:-}" = down ]; then exit; fi
rate="${1:-500}" seconds="${2:-20}"

docker network create floci >/dev/null
docker run -d --name floci --network floci -v /var/run/docker.sock:/var/run/docker.sock \
    -e FLOCI_HOSTNAME=floci -e FLOCI_DOCKER_NETWORK=floci -e FLOCI_SERVICES_EC2_PUBLISH_SECURITY_GROUP_PORTS=false \
    -e FLOCI_SERVICES_ECR_KEEP_RUNNING_ON_SHUTDOWN=false floci/floci:2.7.0 >/dev/null
docker run -d --name floci-terraform --network floci --entrypoint sleep -e AWS_ENDPOINT_URL=http://floci:4566 \
    -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e TF_VAR_allowed_cidrs='["0.0.0.0/0"]' \
    -e TF_VAR_kafka='{"instance_type":"t3.small","heap":"256m"}' \
    -e TF_VAR_cassandra='{"instance_type":"t3.small","heap":"512M"}' hashicorp/terraform:1.17 infinity >/dev/null
docker exec floci-terraform mkdir /infra
tar -C infra -cf - --exclude .terraform --exclude '*.tfstate*' --exclude '*.tfvars' . | docker exec -i floci-terraform tar -C /infra -xf -
wait_for "Floci is up" 60 docker exec floci-terraform wget -qO- http://floci:4566/_floci/health
tf init >/dev/null

# The repositories first: the services need images to start.
tf apply -auto-approve -target aws_ecr_repository.app >/dev/null
for image in chatflow-gateway chatflow-processor; do
    docker tag "$image" "$(tf output -json images | python3 -I -c 'import json, sys; print(json.load(sys.stdin)[sys.argv[1]])' "$image"):latest"
done
tf apply -auto-approve | grep -E '^(Apply|Plan)'

in_network=(docker run --rm --network floci)
healthy() { "${in_network[@]}" --entrypoint curl chatflow-gateway -fsS -m 3 http://floci:9091/health; }
wait_for "All three Cassandra servers have joined" 400 on_server 10.77.2.21 bash -c 'exec 3<>/dev/tcp/10.77.2.21/9042'
wait_for "The read API answers" 200 healthy
healthy; echo

echo "Sending $rate messages/s for $seconds s; killing a Kafka and a Cassandra server halfway"
client="$(docker run -d --network floci -w /repo chatflow-ledger sh -c "java -jar load-testing/custom-client/target/chatflow-client-1.0-SNAPSHOT.jar \
    ws://floci:8080/chat/ $rate $seconds /tmp/out ws://floci:8080/chat/ http://floci:9091 >&2; cat /tmp/out/client.json; cat /tmp/out/acked.txt")"
sleep $((seconds / 2 + 2))
docker kill "$(server 10.77.1.11)" "$(server 10.77.1.21)" >/dev/null
docker wait "$client" >/dev/null

out="$(mktemp -d)"
docker logs "$client" 2>/dev/null > "$out/client"
docker rm "$client" >/dev/null
stored() {
    on_server 10.77.0.21 /opt/app/bin/cqlsh --request-timeout=60 10.77.0.21 \
        -e "CONSISTENCY QUORUM; PAGING 5000; SELECT message FROM chat.messages_by_room" > "$out/stored"
}
wait_for "Cassandra answers with one server down" 60 stored # it can still be asking the dead one
"${in_network[@]}" --entrypoint curl chatflow-gateway -fsS 'http://floci:9091/stats/top?by=rooms&limit=100' > "$out/counts"
python3 -I - "$out" <<'PY'
import json, re, sys, time
read = lambda name: open(f"{sys.argv[1]}/{name}").read()
client, _, acked = read("client").partition("\n")
client, acked = json.loads(client), set(acked.split())
stored = re.findall(r"^\s*([a-z0-9]+-\d+)\s*$", read("stored"), re.M)
result = dict(at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), fault="kill-kafka+cassandra", **client)
result.pop("startedAtMs")
result.update(stored=len(stored), lost=len(acked - set(stored)),
              duplicatesStored=len(stored) - len(set(stored)),
              counted=sum(room["messages"] for room in json.loads(read("counts"))["rooms"]))
print(json.dumps(result))
open("load-testing/results/infra.jsonl", "a").write(json.dumps(result) + "\n")
if not acked or result["lost"] or result["duplicatesStored"] or result["notDelivered"] or result["counted"] != len(stored):
    sys.exit("FAILED")
PY
rm -r "$out"
