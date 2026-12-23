variable "location" {
  description = "Azure region."
  type        = string
  default     = "westeurope"
}

variable "name" {
  description = "Cluster name: prefix of every resource."
  type        = string
  default     = "kib"
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{1,11}$", var.name))
    error_message = "name: 2 to 12 lowercase letters and digits (it prefixes the Key Vault names)."
  }
}

variable "kib_version" {
  description = "kib release installed from GitHub (without the v)."
  type        = string
  default     = "0.5.68"
}

variable "kib_sha256" {
  description = "SHA-256 of kib-VERSION-linux-amd64.tar.gz. Empty: the release's SHA256SUMS is trusted."
  type        = string
  default     = ""
}

variable "kib_download_url" {
  description = "Where kib-VERSION-linux-amd64.tar.gz and SHA256SUMS are. Empty: the GitHub release."
  type        = string
  default     = ""
}

variable "servers" {
  description = "Control-plane VMs: 1, or 3 or 5 sharing the state by Raft."
  type        = number
  default     = 1
  validation {
    condition     = contains([1, 3, 5], var.servers)
    error_message = "servers must be 1, 3 or 5."
  }
}

variable "server_size" {
  type    = string
  default = "Standard_B2s"
}

variable "node_size" {
  type    = string
  default = "Standard_B2s"
}

variable "server_runs_pods" {
  description = "The servers run applications too. With servers = 1 and nodes_min = 0, the cluster is one VM until there is more to do."
  type        = bool
  default     = false
}

variable "nodes_min" {
  description = "Fewest nodes beside the servers. 0 needs servers = 1 and server_runs_pods = true."
  type        = number
  default     = 1
}

variable "nodes_max" {
  type    = number
  default = 5
}

variable "nodes_desired" {
  description = "Nodes at creation; autoscale moves it afterwards (Terraform leaves it alone then)."
  type        = number
  default     = 2
}

variable "cpu_target" {
  description = "Average CPU (percent): above it for 5 minutes, one node more; under half of it for 10 minutes, one less. With nodes_min = 0, the server's CPU brings the first node, and has to be low too for one to go. A burstable size (Standard_B) without CPU credits counts as busy."
  type        = number
  default     = 60
}

variable "ssh_public_key" {
  description = "SSH public key of the azureuser user (Azure's Linux VMs need a key or a password)."
  type        = string
}

variable "api_allowed_cidrs" {
  description = "Where the API's load balancer takes connections from (kubectl). Empty: nowhere; the API also needs the token and CA."
  type        = list(string)
  default     = []
}

variable "vnet_cidr" {
  type    = string
  default = "10.0.0.0/16"
}

variable "pod_network" {
  description = "Pods get A.B.N.0/24 per node (kib server --pod-network)."
  type        = string
  default     = "10.90"
}

variable "telemetry" {
  description = "off: kib sends no usage statistics (TELEMETRY.md)."
  type        = string
  default     = "on"
  validation {
    condition     = contains(["on", "off"], var.telemetry)
    error_message = "telemetry is on or off."
  }
}
