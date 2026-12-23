# The smallest kib cluster on Azure that grows by itself: one VM that runs everything, and a
# scale set of 0 to 4 VMs beside it, which Azure fills and empties on the CPU.
#
#   az login
#   terraform init && terraform apply
#   terraform output -raw kubeconfig_command      # says how to reach it with kubectl
#   terraform destroy
#
# What it costs, and what to know first: ../../README.md, "From one VM".

module "kib" {
  # To copy this file alone: "github.com/pszymkowiak/kib//deploy/terraform/azure"
  source = "../../terraform/azure"

  name     = "kib"
  location = var.location

  # One server, which runs applications too.
  servers          = 1
  server_runs_pods = true

  # The scale set: empty until the server is busy, four VMs at most.
  nodes_min     = 0
  nodes_desired = 0
  nodes_max     = var.nodes_max

  server_size = var.size
  node_size   = var.size

  ssh_public_key    = var.ssh_public_key
  api_allowed_cidrs = var.api_allowed_cidrs
}

variable "location" {
  description = "Azure region."
  type        = string
  default     = "westeurope"
}

variable "size" {
  description = "Size of every VM. Standard_B1ms: 2 GiB and 20% of a CPU, more in bursts; Standard_D2as_v6: 8 GiB and two CPUs of its own."
  type        = string
  default     = "Standard_B1ms"
}

variable "nodes_max" {
  description = "Most VMs Azure may add beside the first."
  type        = number
  default     = 4
}

variable "ssh_public_key" {
  description = "Your SSH public key (Azure asks for one)."
  type        = string
}

variable "api_allowed_cidrs" {
  description = "Where kubectl may come from: [\"YOUR.ADDRESS/32\"]. Empty: nowhere."
  type        = list(string)
  default     = []
}

output "api_url" {
  value = module.kib.api_url
}

output "node_vault" {
  description = "The Key Vault kubeconfig.sh reads."
  value       = module.kib.node_vault
}

output "kubeconfig_command" {
  description = "Writes ./kubeconfig, once the server has booted (about 5 minutes)."
  value       = module.kib.kubeconfig_command
}
