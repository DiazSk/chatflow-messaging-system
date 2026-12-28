# ChatFlow on AWS

Terraform for the three-node setup:

| Part | Runs on |
|---|---|
| Kafka ×3, Cassandra ×3 | EC2 servers, one of each per zone, with fixed addresses |
| `gateway` ×2, `history`, `fanout`, `analytics`, `api` | ECS Fargate |
| Redis | ElastiCache, one small node |
| Way in | A network load balancer: port 8080 for chat, 9091 for the read API |

**What has been tested where:** the full setup only on an emulator. On real AWS, a [version on plain servers](#without-ecs-and-elasticache) that has the same network, load balancer, Kafka and Cassandra, but no ECS or ElastiCache.

## Test it without an AWS account

Needs Python 3 and Docker, with about 6 GB of memory, and takes about 8 minutes:

```bash
docker compose build
docker build -t chatflow-ledger -f load-testing/Dockerfile .
./infra/floci.sh
```

It applies the Terraform to [Floci](https://github.com/floci-io/floci), which runs every server and service as a real container, and sends messages through the load balancer. Halfway it kills one Kafka and one Cassandra server. Every confirmed message must then be stored once, counted once and delivered. Finally it destroys everything.

What this does not show:

- **Speed on AWS.** All "servers" share one machine.
- **The firewall rules.** Floci accepts the security groups but does not enforce them here.
- **Restarts.** On real servers systemd restarts Kafka and Cassandra. Floci's servers have no systemd.

The test on real AWS covers the last two.

## Run it on AWS

This costs money for as long as it exists: six servers, six containers, a load balancer and a Redis node. Destroy it when you are done.

```bash
cd infra
terraform init
export TF_VAR_allowed_cidrs='["203.0.113.7/32"]'   # your address; ChatFlow has no login
terraform apply -target aws_ecr_repository.app     # first the place to push the images to
```

Build and push both images from the top of the repo, using the addresses that `terraform output images` shows. They must be x86 images. Then create the rest:

```bash
terraform apply
```

Kafka and Cassandra install themselves on first boot, and Cassandra's nodes join one after the other, so the first messages take several minutes. `terraform output chat` and `terraform output api` show where to connect. At the end:

```bash
terraform destroy
```

- **Accounts that cannot create roles:** set `execution_role_arn` to an existing role that ECS may use.
- **No SSH:** to get onto a server, set `instance_profile` to one that allows Session Manager.
- **Changing a server's settings:** the setup scripts run only on first boot, so change a running server by hand, or replace one at a time with `terraform apply -replace`. A replaced server starts empty, and a replaced Cassandra node must first be [removed from the cluster](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/topo_changes.html).
- **State is a local file.** Move it to S3 before more than one person uses this.

## Without ECS and ElastiCache

Some accounts, such as the AWS Academy lab I used, allow neither. `servers_only` runs ChatFlow's services on two plain servers and Redis on a third. Nine servers and a load balancer cost roughly $0.50 an hour. It needs Java 21, Python 3, the AWS CLI and an SSH key:

```bash
mvn -DskipTests package
export TF_VAR_servers_only=true TF_VAR_ssh_public_key="$(cat ~/.ssh/id_ed25519.pub)" SSH_KEY=~/.ssh/id_ed25519
export TF_VAR_allowed_cidrs='["203.0.113.7/32"]'   # your address
export TF_VAR_cassandra='{instance_type="t3.medium",heap="1536M"}'   # if larger servers are not allowed
terraform -chdir=infra init && terraform -chdir=infra apply
./infra/aws-test.sh install
./infra/aws-test.sh firewall
./infra/aws-test.sh run cut-power
terraform -chdir=infra destroy
```

`./infra/aws-test.sh` alone lists the other failures it can cause. [Results](../docs/results.md#on-real-aws).

If one of the two service servers is lost, nothing moves its services to the other. ECS would do that.

## Why it is built this way

- **Kafka on plain servers, not Amazon MSK.** The point is to be able to kill a server and to know every setting that decides whether a message is safe. MSK would be less work to run.
- **No private subnets.** They need a NAT gateway for downloads, which is billed by the hour. The security groups only let the load balancer in from outside.
- **Separate subnets for the servers.** In the first test, containers were given nine addresses in a row up to the one kept for a Cassandra server. One more could have taken it.
