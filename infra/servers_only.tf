# With servers_only: ChatFlow's services on two plain servers and Redis on a third, in place of ECS and
# ElastiCache. Nothing moves a service to another server if its own one is lost; ECS would.

locals {
  app_servers = var.servers_only ? [["gateway", "history", "api"], ["gateway", "fanout", "analytics"]] : []
  behind_lb = merge([for i, roles in local.app_servers : {
    for role in roles : "${role}-${i + 1}" => { role = role, server = i } if local.services[role].port != null
  }]...)
}

resource "aws_key_pair" "admin" {
  count      = var.servers_only ? 1 : 0
  key_name   = "chatflow"
  public_key = var.ssh_public_key
}

resource "aws_instance" "app" {
  count                  = length(local.app_servers)
  ami                    = local.ami
  instance_type          = "t3.medium"
  subnet_id              = aws_subnet.services[count.index].id
  vpc_security_group_ids = [aws_security_group.internal.id]
  key_name               = aws_key_pair.admin[0].key_name
  user_data = templatefile("${path.module}/app.sh.tftpl", {
    roles       = local.app_servers[count.index]
    environment = local.environment
  })

  root_block_device {
    volume_type = "gp3"
    encrypted   = true
  }
  metadata_options { http_tokens = "required" }
  lifecycle { ignore_changes = [ami, user_data] } # see servers.tf
  tags       = { Name = "chatflow-app-${count.index + 1}" }
  depends_on = [aws_default_route_table.main]
}

resource "aws_instance" "redis" {
  count                  = var.servers_only ? 1 : 0
  ami                    = local.ami
  instance_type          = "t3.micro"
  subnet_id              = aws_subnet.services[2].id
  vpc_security_group_ids = [aws_security_group.internal.id]
  key_name               = aws_key_pair.admin[0].key_name
  user_data              = <<-CONF
    #!/bin/bash
    set -euxo pipefail
    dnf install -y -q docker
    systemctl enable --now docker
    docker run -d --name redis --restart always --network host redis:7.4-alpine
  CONF

  root_block_device {
    volume_type = "gp3"
    encrypted   = true
  }
  metadata_options { http_tokens = "required" }
  lifecycle { ignore_changes = [ami, user_data] }
  tags       = { Name = "chatflow-redis" }
  depends_on = [aws_default_route_table.main]
}

resource "aws_lb_target_group_attachment" "app" {
  for_each         = local.behind_lb
  target_group_arn = aws_lb_target_group.app[each.value.role].arn
  target_id        = aws_instance.app[each.value.server].private_ip
}
