output "api_url" {
  description = "The API, through the load balancer (reachable from api_allowed_cidrs only)."
  value       = "https://${azurerm_public_ip.lb.ip_address}:6443"
}

output "server_private_ips" {
  value = local.server_ips
}

output "node_vault" {
  value = local.vault_node
}

output "kubeconfig_command" {
  description = "Writes ./kubeconfig from the node Key Vault (with your az login), once server 1 has made the secrets."
  value       = "../../kubeconfig.sh azure ${local.vault_node} https://${azurerm_public_ip.lb.ip_address}:6443 > kubeconfig && KUBECONFIG=$PWD/kubeconfig kubectl get nodes"
}
