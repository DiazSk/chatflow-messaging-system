output "chat" { value = "ws://${aws_lb.main.dns_name}:8080/chat/room1" }

output "api" { value = "http://${aws_lb.main.dns_name}:9091" }

output "images" {
  description = "Where to push the two images."
  value       = { for name, repo in aws_ecr_repository.app : name => repo.repository_url }
}

output "servers" {
  description = "Name, ID and public address of every server."
  value = { for s in concat(aws_instance.kafka, aws_instance.cassandra, aws_instance.app, aws_instance.redis) :
  s.tags.Name => { id = s.id, ip = s.public_ip } }
}
