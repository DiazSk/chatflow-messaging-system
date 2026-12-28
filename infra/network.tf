terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags { tags = { Project = "chatflow" } }
}

data "aws_availability_zones" "available" { state = "available" }

resource "aws_vpc" "main" {
  cidr_block           = "10.77.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "chatflow" }
}

resource "aws_internet_gateway" "main" { vpc_id = aws_vpc.main.id }

# In each of three zones, one subnet for the Kafka and Cassandra servers and one for everything else. In a
# shared one, a container or load balancer that starts first could be given a server's fixed address.
# All are public so that servers can download packages without a NAT gateway, which is billed by the hour.
# The security groups keep others out.
resource "aws_subnet" "servers" {
  count                   = 3
  vpc_id                  = aws_vpc.main.id
  cidr_block              = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index)
  availability_zone       = data.aws_availability_zones.available.names[count.index]
  map_public_ip_on_launch = true
  tags                    = { Name = "chatflow-servers-${count.index + 1}" }
}

resource "aws_subnet" "services" {
  count                   = 3
  vpc_id                  = aws_vpc.main.id
  cidr_block              = cidrsubnet(aws_vpc.main.cidr_block, 8, 10 + count.index)
  availability_zone       = data.aws_availability_zones.available.names[count.index]
  map_public_ip_on_launch = true
  tags                    = { Name = "chatflow-services-${count.index + 1}" }
}

# Every subnet uses the VPC's main route table, so one route covers them all.
resource "aws_default_route_table" "main" {
  default_route_table_id = aws_vpc.main.default_route_table_id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
}

# The only way in from outside.
resource "aws_security_group" "load_balancer" {
  name        = "chatflow-load-balancer"
  description = "Chat and read API"
  vpc_id      = aws_vpc.main.id

  dynamic "ingress" {
    for_each = [8080, 9091]
    content {
      from_port   = ingress.value
      to_port     = ingress.value
      protocol    = "tcp"
      cidr_blocks = var.allowed_cidrs
    }
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = [aws_vpc.main.cidr_block]
  }
}

resource "aws_security_group" "internal" {
  name        = "chatflow-internal"
  description = "Everything behind the load balancer"
  vpc_id      = aws_vpc.main.id

  ingress {
    description = "Each other"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    self        = true
  }
  dynamic "ingress" {
    for_each = [8080, 8081, 9091] # 8081 is the gateways' health check
    content {
      from_port       = ingress.value
      to_port         = ingress.value
      protocol        = "tcp"
      security_groups = [aws_security_group.load_balancer.id]
    }
  }
  dynamic "ingress" {
    for_each = var.servers_only ? [22] : []
    content {
      from_port   = ingress.value
      to_port     = ingress.value
      protocol    = "tcp"
      cidr_blocks = var.allowed_cidrs
    }
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}
