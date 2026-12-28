# Kafka and Cassandra: three servers each, one per zone, so losing a server or a zone leaves two copies
# of everything. Their addresses are fixed because the nodes and all clients are told them up front.

locals {
  kafka_ips     = [for s in aws_subnet.servers : cidrhost(s.cidr_block, 11)]
  cassandra_ips = [for s in aws_subnet.servers : cidrhost(s.cidr_block, 21)]
  ami           = var.ami != "" ? var.ami : data.aws_ssm_parameter.al2023[0].value
}

data "aws_ssm_parameter" "al2023" {
  count = var.ami == "" ? 1 : 0
  name  = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

resource "aws_instance" "kafka" {
  count                  = 3
  ami                    = local.ami
  instance_type          = var.kafka.instance_type
  subnet_id              = aws_subnet.servers[count.index].id
  private_ip             = local.kafka_ips[count.index]
  vpc_security_group_ids = [aws_security_group.internal.id]
  iam_instance_profile   = var.instance_profile
  key_name               = one(aws_key_pair.admin[*].key_name)
  user_data = join("\n", [file("${path.module}/server.sh"), templatefile("${path.module}/kafka.sh.tftpl", {
    id   = count.index + 1
    ips  = local.kafka_ips
    heap = var.kafka.heap
  })])

  root_block_device {
    volume_type = "gp3"
    volume_size = var.disk_gb
    encrypted   = true
  }
  metadata_options { http_tokens = "required" }
  # A newer Amazon Linux must not replace a server that holds data. user_data only runs on first boot, so
  # changing it would restart all three servers at once and do nothing else.
  lifecycle { ignore_changes = [ami, user_data] }
  tags       = { Name = "chatflow-kafka-${count.index + 1}" }
  depends_on = [aws_default_route_table.main]
}

resource "aws_instance" "cassandra" {
  count                  = 3
  ami                    = local.ami
  instance_type          = var.cassandra.instance_type
  subnet_id              = aws_subnet.servers[count.index].id
  private_ip             = local.cassandra_ips[count.index]
  vpc_security_group_ids = [aws_security_group.internal.id]
  iam_instance_profile   = var.instance_profile
  key_name               = one(aws_key_pair.admin[*].key_name)
  user_data = join("\n", [file("${path.module}/server.sh"), templatefile("${path.module}/cassandra.sh.tftpl", {
    index = count.index
    ips   = local.cassandra_ips
    heap  = var.cassandra.heap
  })])

  root_block_device {
    volume_type = "gp3"
    volume_size = var.disk_gb
    encrypted   = true
  }
  metadata_options { http_tokens = "required" }
  lifecycle { ignore_changes = [ami, user_data] } # see above
  tags       = { Name = "chatflow-cassandra-${count.index + 1}" }
  depends_on = [aws_default_route_table.main]
}
