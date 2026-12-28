variable "allowed_cidrs" {
  description = "Who may reach the chat and the read API. ChatFlow has no login, so list only addresses you trust."
  type        = list(string)
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "image_tag" {
  description = "Tag of the two images in ECR."
  type        = string
  default     = "latest"
}

variable "ami" {
  description = "Amazon Linux 2023, x86. Empty means the newest one."
  type        = string
  default     = ""
}

variable "kafka" {
  description = "Size of each of the three Kafka servers."
  type        = object({ instance_type = string, heap = string })
  default     = { instance_type = "t3.medium", heap = "1g" }
}

variable "cassandra" {
  description = "Size of each of the three Cassandra servers."
  type        = object({ instance_type = string, heap = string })
  default     = { instance_type = "t3.large", heap = "2G" }
}

variable "disk_gb" {
  description = "Disk of each Kafka and Cassandra server."
  type        = number
  default     = 30
}

variable "execution_role_arn" {
  description = "Role that lets ECS pull images and write logs. Empty means create one, which some accounts do not allow."
  type        = string
  default     = ""
}

variable "servers_only" {
  description = "Run ChatFlow's services and Redis on plain servers too, for accounts without ECS and ElastiCache."
  type        = bool
  default     = false
}

variable "ssh_public_key" {
  description = "With servers_only: the key that may log in from allowed_cidrs, to copy the jars there."
  type        = string
  default     = ""
}

variable "instance_profile" {
  description = "Instance profile for the servers, for example one that allows Session Manager. They have no SSH access."
  type        = string
  default     = null
}
