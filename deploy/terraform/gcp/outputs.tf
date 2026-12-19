output "api_url" {
  description = "The API, through the load balancer (reachable from api_allowed_cidrs only)."
  value       = "https://${google_compute_address.api.address}:6443"
}

output "server_private_ips" {
  value = local.server_ips
}

output "kubeconfig_command" {
  description = "Writes ./kubeconfig from Secret Manager (with your gcloud login), once server 1 has made the secrets."
  value       = "../../kubeconfig.sh gcp ${var.project} ${var.name}- https://${google_compute_address.api.address}:6443 > kubeconfig && KUBECONFIG=$PWD/kubeconfig kubectl get nodes"
}
