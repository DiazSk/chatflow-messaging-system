# ChatFlow's own services. They keep nothing on disk, so ECS can replace any of them at any time.

locals {
  services = {
    gateway   = { image = "chatflow-gateway", copies = 2, port = 8080, health_port = 8081 }
    history   = { image = "chatflow-processor", copies = 1, port = null, health_port = null }
    fanout    = { image = "chatflow-processor", copies = 1, port = null, health_port = null }
    analytics = { image = "chatflow-processor", copies = 1, port = null, health_port = null }
    api       = { image = "chatflow-processor", copies = 1, port = 9091, health_port = 9091 }
  }
  public_services = { for name, s in local.services : name => s if s.port != null }
  on_ecs          = { for name, s in local.services : name => s if !var.servers_only } # else see servers_only.tf

  redis_host = var.servers_only ? aws_instance.redis[0].private_ip : aws_elasticache_cluster.redis[0].cache_nodes[0].address
  environment = {
    KAFKA_BOOTSTRAP    = join(",", [for ip in local.kafka_ips : "${ip}:9092"])
    KAFKA_REPLICAS     = "3"
    CASSANDRA_HOST     = join(",", local.cassandra_ips)
    CASSANDRA_REPLICAS = "3"
    REDIS_HOST         = local.redis_host
  }
}

resource "aws_ecr_repository" "app" {
  for_each     = toset(var.servers_only ? [] : ["chatflow-gateway", "chatflow-processor"])
  name         = each.key
  force_delete = true
}

resource "aws_cloudwatch_log_group" "app" {
  count             = var.servers_only ? 0 : 1
  name              = "/chatflow"
  retention_in_days = 7
}

resource "aws_iam_role" "execution" {
  count = var.execution_role_arn == "" && !var.servers_only ? 1 : 0
  name  = "chatflow-execution"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "ecs-tasks.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "execution" {
  count      = length(aws_iam_role.execution)
  role       = aws_iam_role.execution[0].name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_elasticache_subnet_group" "redis" {
  count      = var.servers_only ? 0 : 1
  name       = "chatflow"
  subnet_ids = aws_subnet.services[*].id
}

# One node: live delivery pauses without it, and clients then catch up from Cassandra. The counters are
# lost with it and rebuilt from the seven days that Kafka keeps.
resource "aws_elasticache_cluster" "redis" {
  count              = var.servers_only ? 0 : 1
  cluster_id         = "chatflow"
  engine             = "redis"
  engine_version     = "7.1"
  node_type          = "cache.t3.micro"
  num_cache_nodes    = 1
  subnet_group_name  = aws_elasticache_subnet_group.redis[0].name
  security_group_ids = [aws_security_group.internal.id]
}

resource "aws_ecs_cluster" "main" {
  count = var.servers_only ? 0 : 1
  name  = "chatflow"
}

resource "aws_ecs_task_definition" "app" {
  for_each                 = local.on_ecs
  family                   = "chatflow-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  # A quarter of a CPU is enough once Java has warmed up. Just after a start it is not: with it, half the
  # messages took up to 158 ms to confirm instead of 11, and recovering from a dead broker took longer.
  cpu                = 1024
  memory             = 2048
  execution_role_arn = var.execution_role_arn != "" ? var.execution_role_arn : aws_iam_role.execution[0].arn

  container_definitions = jsonencode([{
    name         = each.key
    image        = "${aws_ecr_repository.app[each.value.image].repository_url}:${var.image_tag}"
    essential    = true
    portMappings = [for port in distinct(compact([each.value.port, each.value.health_port])) : { containerPort = tonumber(port) }]
    environment = [for name, value in merge(local.environment, {
      ROLE              = each.key # the gateway ignores it
      JAVA_TOOL_OPTIONS = "-XX:MaxRAMPercentage=50 -Djava.net.preferIPv4Stack=true"
    }) : { name = name, value = value }]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.app[0].name
        awslogs-region        = var.region
        awslogs-stream-prefix = "ecs"
      }
    }
  }])
}

# A service that starts before Kafka and Cassandra are up exits, and ECS starts it again.
resource "aws_ecs_service" "app" {
  for_each                          = local.on_ecs
  name                              = each.key
  cluster                           = aws_ecs_cluster.main[0].id
  task_definition                   = aws_ecs_task_definition.app[each.key].arn
  desired_count                     = each.value.copies
  launch_type                       = "FARGATE"
  health_check_grace_period_seconds = each.value.port == null ? null : 600 # the first start waits for Cassandra

  network_configuration {
    subnets          = aws_subnet.services[*].id
    security_groups  = [aws_security_group.internal.id]
    assign_public_ip = true # to pull the image without a NAT gateway
  }

  dynamic "load_balancer" {
    for_each = each.value.port == null ? [] : [each.value.port]
    content {
      target_group_arn = aws_lb_target_group.app[each.key].arn
      container_name   = each.key
      container_port   = load_balancer.value
    }
  }

  depends_on = [aws_lb_listener.app, aws_iam_role_policy_attachment.execution, aws_default_route_table.main]
}

# A network load balancer: chat connections stay open for hours, and it passes them through untouched.
resource "aws_lb" "main" {
  name               = "chatflow"
  load_balancer_type = "network"
  subnets            = aws_subnet.services[*].id
  security_groups    = [aws_security_group.load_balancer.id]

  # Without this, each zone's address only reaches servers in its own zone, and not every zone runs every service.
  enable_cross_zone_load_balancing = true
}

resource "aws_lb_target_group" "app" {
  for_each             = local.public_services
  name                 = "chatflow-${each.key}"
  port                 = each.value.port
  protocol             = "TCP"
  target_type          = "ip"
  vpc_id               = aws_vpc.main.id
  deregistration_delay = 30

  health_check {
    protocol            = "HTTP"
    port                = each.value.health_port
    path                = "/health"
    interval            = 10
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}

resource "aws_lb_listener" "app" {
  for_each          = local.public_services
  load_balancer_arn = aws_lb.main.arn
  port              = each.value.port
  protocol          = "TCP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app[each.key].arn
  }
}
