output "api_url" {
  description = "The API, through the load balancer (reachable from api_allowed_cidrs only)."
  value       = "https://${aws_lb.api.dns_name}:6443"
}

output "server_private_ips" {
  value = local.server_ips
}

output "kubeconfig_command" {
  description = "Writes ./kubeconfig from Secrets Manager (with your AWS credentials), once server 1 has made the secrets."
  value       = "../../kubeconfig.sh aws ${var.region} ${var.name}/ https://${aws_lb.api.dns_name}:6443 > kubeconfig && KUBECONFIG=$PWD/kubeconfig kubectl get nodes"
}
