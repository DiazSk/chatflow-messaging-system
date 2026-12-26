output "chat" { value = "ws://${aws_lb.main.dns_name}:8080/chat/room1" }

output "api" { value = "http://${aws_lb.main.dns_name}:9091" }

output "images" {
  description = "Where to push the two images."
  value       = { for name, repo in aws_ecr_repository.app : name => repo.repository_url }
}
