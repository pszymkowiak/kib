variable "project" {
  description = "Google Cloud project ID."
  type        = string
}

variable "region" {
  description = "Google Cloud region (the nodes' group spreads over its zones)."
  type        = string
  default     = "europe-west1"
}

variable "zone" {
  description = "Zone of the control plane."
  type        = string
  default     = "europe-west1-b"
}

variable "name" {
  description = "Cluster name: prefix of every resource and of the secrets' names."
  type        = string
  default     = "kib"
}

variable "kib_version" {
  description = "kib release installed from GitHub (without the v)."
  type        = string
  default     = "0.5.67"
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

variable "server_type" {
  description = "Machine type of the control plane."
  type        = string
  default     = "e2-medium"
}

variable "node_type" {
  description = "Machine type of the nodes."
  type        = string
  default     = "e2-medium"
}

variable "server_runs_pods" {
  description = "The servers run applications too. With servers = 1 and nodes_min = 0, the cluster is one VM until there is more to do."
  type        = bool
  default     = false
}

variable "nodes_min" {
  description = "Nodes at creation and at least (the autoscaler starts from it). 0 needs servers = 1 and server_runs_pods = true."
  type        = number
  default     = 1
}

variable "nodes_max" {
  type    = number
  default = 5
}

variable "cpu_target" {
  description = "Average CPU (percent) the group's autoscaler keeps."
  type        = number
  default     = 60
}

variable "ssh_public_key" {
  description = "An SSH public key for the ubuntu user. Empty: no key (OS Login or `gcloud compute ssh` instead)."
  type        = string
  default     = ""
}

variable "ssh_allowed_cidrs" {
  description = "Where SSH is allowed from (the VMs have no public address: through IAP, 35.235.240.0/20). Empty: nowhere."
  type        = list(string)
  default     = []
}

variable "api_allowed_cidrs" {
  description = "Where the API's load balancer takes connections from (kubectl). Empty: nowhere; the API also needs the token and CA."
  type        = list(string)
  default     = []
}

variable "subnet_cidr" {
  type    = string
  default = "10.0.1.0/24"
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
