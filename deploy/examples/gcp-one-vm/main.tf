# The smallest kib cluster on Google Cloud that grows by itself: one VM that runs everything,
# and a managed instance group of 0 to 4 VMs beside it, which Google fills and empties by need.
#
#   gcloud auth application-default login
#   gcloud services enable compute.googleapis.com secretmanager.googleapis.com \
#     monitoring.googleapis.com iam.googleapis.com cloudresourcemanager.googleapis.com
#   terraform init && terraform apply
#   terraform output -raw kubeconfig_command      # says how to reach it with kubectl
#   terraform destroy
#
# What to know first: ../../README.md, "From one VM".

module "kib" {
  # To copy this file alone: "github.com/pszymkowiak/kib//deploy/terraform/gcp"
  source = "../../terraform/gcp"

  name    = "kib"
  project = var.project
  region  = var.region
  zone    = "${var.region}-b"

  # One server, which runs applications too.
  servers          = 1
  server_runs_pods = true

  # The group: empty until the server says a VM is needed, four at most.
  nodes_min = 0
  nodes_max = var.nodes_max

  # Types with a CPU of their own: not e2-micro, e2-small or e2-medium, which share theirs.
  server_type = var.type
  node_type   = var.type

  api_allowed_cidrs = var.api_allowed_cidrs
}

variable "project" {
  description = "Google Cloud project ID."
  type        = string
}

variable "region" {
  description = "Google Cloud region."
  type        = string
  default     = "europe-west1"
}

variable "type" {
  description = "Machine type of every VM."
  type        = string
  default     = "e2-standard-2"
}

variable "nodes_max" {
  description = "Most VMs Google may add beside the first."
  type        = number
  default     = 4
}

variable "api_allowed_cidrs" {
  description = "Where kubectl may come from: [\"YOUR.ADDRESS/32\"]. Empty: nowhere."
  type        = list(string)
  default     = []
}

output "api_url" {
  value = module.kib.api_url
}

output "kubeconfig_command" {
  description = "Writes ./kubeconfig, once the server has booted (about 2 minutes)."
  value       = module.kib.kubeconfig_command
}
