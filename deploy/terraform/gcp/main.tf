# A kib cluster on Google Cloud: the control plane on 1, 3 or 5 VMs (Raft) behind an external
# passthrough Network Load Balancer, the nodes in a regional Managed Instance Group that
# installs kib at boot. The cluster's CA, token and service-account key are made by the first
# server and kept in Secret Manager. See ../../README.md.

terraform {
  required_version = ">= 1.5"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}

provider "google" {
  project = var.project
  region  = var.region
}

locals {
  server_ips = [for i in range(var.servers) : cidrhost(var.subnet_cidr, 10 + i)]
  raft_peers = var.servers > 1 ? join(",", [for i, ip in local.server_ips : "${i + 1}=${ip}:6443"]) : ""
  pod_cidr   = "${var.pod_network}.0.0/16"
  secrets    = ["ca-crt", "token", "ca-key", "sa-key"]
  common = {
    KIB_CLOUD       = "gcp"
    KIB_CLUSTER     = var.name
    KIB_VERSION     = var.kib_version
    KIB_TELEMETRY   = var.telemetry
    KIB_SERVER_PODS = var.server_runs_pods ? "on" : "off"
    # The server tells Google how many VMs the group should have (kib-gcp-size).
    KIB_GROUP_FROM_ZERO = local.from_zero ? "on" : "off"
    KIB_CPU_TARGET      = tostring(var.cpu_target)
    KIB_SHA256          = var.kib_sha256
    KIB_DOWNLOAD_URL    = var.kib_download_url
    KIB_POD_NETWORK     = var.pod_network
    KIB_SERVERS         = join(",", local.server_ips)
    KIB_PROJECT         = var.project
    KIB_SECRET_PREFIX   = "${var.name}-"
    # A deleted VM gets about 90 s of shutdown.
    KIB_DRAIN_TIMEOUT = "60"
  }
  from_zero = var.nodes_min == 0
  # The cluster's own metric: two in one project do not delete each other's.
  group_size = "custom.googleapis.com/kib/${replace(var.name, "-", "_")}/group_size"
  # Their CPU is shared: a guest that has all it may get still sees half of it idle.
  shared_cpu = "^(e2-(micro|small|medium)|f1-micro|g1-small)$"
  lib        = file("${path.module}/../../cloud-init/lib.sh")
  image      = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
  ssh_keys   = var.ssh_public_key == "" ? {} : { ssh-keys = "ubuntu:${var.ssh_public_key}" }
}

# The network: each VM gets a /24 of the pods' secondary range as an alias IP range (its pod
# network, routed to it by the VPC); no public address, outbound through Cloud NAT.
resource "google_compute_network" "main" {
  name                    = var.name
  auto_create_subnetworks = false
}

resource "google_compute_subnetwork" "main" {
  name          = var.name
  network       = google_compute_network.main.id
  region        = var.region
  ip_cidr_range = var.subnet_cidr
  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = local.pod_cidr
  }
}

resource "google_compute_router" "main" {
  name    = var.name
  network = google_compute_network.main.id
  region  = var.region
}

resource "google_compute_router_nat" "main" {
  name                               = var.name
  router                             = google_compute_router.main.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
}

resource "google_compute_firewall" "internal" {
  name          = "${var.name}-internal"
  network       = google_compute_network.main.id
  source_ranges = [var.subnet_cidr, local.pod_cidr]
  target_tags   = [var.name]
  allow {
    protocol = "all"
  }
}

# The API from api_allowed_cidrs (the load balancer keeps the client's address) and from
# Google's health checks.
resource "google_compute_firewall" "api" {
  name          = "${var.name}-api"
  network       = google_compute_network.main.id
  source_ranges = concat(var.api_allowed_cidrs, ["35.191.0.0/16", "209.85.152.0/22", "209.85.204.0/22"])
  target_tags   = ["${var.name}-server"]
  allow {
    protocol = "tcp"
    ports    = ["6443"]
  }
}

resource "google_compute_firewall" "ssh" {
  count         = length(var.ssh_allowed_cidrs) > 0 ? 1 : 0
  name          = "${var.name}-ssh"
  network       = google_compute_network.main.id
  source_ranges = var.ssh_allowed_cidrs
  target_tags   = [var.name]
  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}

# The secrets, empty: server 1 adds their versions.
resource "google_secret_manager_secret" "kib" {
  for_each  = toset(local.secrets)
  secret_id = "${var.name}-${each.value}"
  replication {
    auto {}
  }
}

# Identities: servers read and add to the four secrets; nodes read the CA certificate and the
# token only.
resource "google_service_account" "server" {
  account_id   = "${var.name}-server"
  display_name = "kib control plane"
}

resource "google_service_account" "node" {
  account_id   = "${var.name}-node"
  display_name = "kib node"
}

resource "google_secret_manager_secret_iam_member" "server" {
  for_each  = { for p in setproduct(local.secrets, ["roles/secretmanager.secretAccessor", "roles/secretmanager.secretVersionAdder"]) : "${p[0]} ${p[1]}" => p }
  secret_id = google_secret_manager_secret.kib[each.value[0]].id
  role      = each.value[1]
  member    = "serviceAccount:${google_service_account.server.email}"
}

# With a group that starts from nothing, the server writes the metric its autoscaler follows.
resource "google_project_iam_member" "server_writes_metrics" {
  count   = local.from_zero ? 1 : 0
  project = var.project
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.server.email}"
}

# The first value would make it: declared here to be deleted with the rest, after the server,
# whose next value would make it again. The autoscaler says CUSTOM_METRIC_INVALID until some
# time after the first value, a minute after the server's boot, and follows it all the same.
resource "google_monitoring_metric_descriptor" "group_size" {
  count        = local.from_zero ? 1 : 0
  type         = local.group_size
  display_name = "kib: VMs needed beside the server"
  description  = "Written every minute by the server of a kib cluster whose group may be empty; label group_name."
  metric_kind  = "GAUGE"
  value_type   = "INT64"
  labels {
    key = "group_name"
  }
}

resource "google_secret_manager_secret_iam_member" "node" {
  for_each  = toset(["ca-crt", "token"])
  secret_id = google_secret_manager_secret.kib[each.value].id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.node.email}"
}

# The control plane: fixed private addresses (the Raft members and the nodes name them).
resource "google_compute_instance" "server" {
  count          = var.servers
  name           = "${var.name}-server-${count.index + 1}"
  zone           = var.zone
  machine_type   = var.server_type
  can_ip_forward = true
  tags           = [var.name, "${var.name}-server"]
  boot_disk {
    initialize_params {
      image = local.image
      size  = 30
      type  = "pd-balanced"
    }
  }
  network_interface {
    subnetwork = google_compute_subnetwork.main.id
    network_ip = local.server_ips[count.index]
    alias_ip_range {
      ip_cidr_range         = "/24"
      subnetwork_range_name = "pods"
    }
  }
  service_account {
    email  = google_service_account.server.email
    scopes = ["cloud-platform"]
  }
  metadata = merge(local.ssh_keys, {
    user-data = join("\n", [
      "#!/bin/bash",
      join("\n", [for k, v in merge(local.common, {
        KIB_RAFT_ID    = tostring(count.index + 1)
        KIB_RAFT_PEERS = local.raft_peers
        KIB_API_HOST   = google_compute_address.api.address
      }) : "${k}='${v}'"]),
      local.lib,
      file("${path.module}/../../cloud-init/server.sh"),
    ])
  })
  # The state is on this disk: a new image or boot script does not replace a server.
  lifecycle {
    ignore_changes = [metadata["user-data"], boot_disk[0].initialize_params[0].image]
  }
  depends_on = [google_secret_manager_secret_iam_member.server, google_compute_router_nat.main, google_monitoring_metric_descriptor.group_size]
}

# The API's load balancer, for clients (kubectl); nodes talk to the servers directly.
resource "google_compute_address" "api" {
  name   = "${var.name}-api"
  region = var.region
}

resource "google_compute_instance_group" "servers" {
  name      = "${var.name}-servers"
  zone      = var.zone
  instances = google_compute_instance.server[*].self_link
}

resource "google_compute_region_health_check" "api" {
  name   = "${var.name}-api"
  region = var.region
  tcp_health_check {
    port = 6443
  }
}

resource "google_compute_region_backend_service" "api" {
  name                  = "${var.name}-api"
  region                = var.region
  protocol              = "TCP"
  load_balancing_scheme = "EXTERNAL"
  health_checks         = [google_compute_region_health_check.api.id]
  backend {
    group          = google_compute_instance_group.servers.id
    balancing_mode = "CONNECTION"
  }
}

resource "google_compute_forwarding_rule" "api" {
  name                  = "${var.name}-api"
  region                = var.region
  ip_address            = google_compute_address.api.address
  ip_protocol           = "TCP"
  ports                 = ["6443"]
  load_balancing_scheme = "EXTERNAL"
  backend_service       = google_compute_region_backend_service.api.id
}

# The nodes: identical VMs from a template, kib installed at boot.
resource "google_compute_instance_template" "node" {
  name_prefix    = "${var.name}-node-"
  machine_type   = var.node_type
  can_ip_forward = true
  tags           = [var.name]
  disk {
    source_image = local.image
    disk_size_gb = 30
    disk_type    = "pd-balanced"
    boot         = true
    auto_delete  = true
  }
  network_interface {
    subnetwork = google_compute_subnetwork.main.id
    alias_ip_range {
      ip_cidr_range         = "/24"
      subnetwork_range_name = "pods"
    }
  }
  service_account {
    email  = google_service_account.node.email
    scopes = ["cloud-platform"]
  }
  metadata = merge(local.ssh_keys, {
    user-data = join("\n", [
      "#!/bin/bash",
      join("\n", [for k, v in local.common : "${k}='${v}'"]),
      local.lib,
      file("${path.module}/../../cloud-init/node.sh"),
    ])
  })
  lifecycle {
    create_before_destroy = true
  }
}

resource "google_compute_region_instance_group_manager" "nodes" {
  name               = "${var.name}-nodes"
  region             = var.region
  base_instance_name = "${var.name}-node"
  version {
    instance_template = google_compute_instance_template.node.id
  }
  depends_on = [google_compute_instance.server, google_secret_manager_secret_iam_member.node]
}

# Google adds and removes the nodes, on a metric: the group's average CPU, or, for a group that
# may be empty and has none, how many VMs the server says are needed (kib-gcp-size).
resource "google_compute_region_autoscaler" "nodes" {
  name   = "${var.name}-nodes"
  region = var.region
  target = google_compute_region_instance_group_manager.nodes.id
  autoscaling_policy {
    min_replicas    = var.nodes_min
    max_replicas    = var.nodes_max
    cooldown_period = 180
    dynamic "cpu_utilization" {
      for_each = local.from_zero ? [] : [var.cpu_target / 100]
      content {
        target = cpu_utilization.value
      }
    }
    dynamic "metric" {
      for_each = local.from_zero ? [local.group_size] : []
      content {
        name                       = metric.value
        filter                     = "metric.labels.group_name = \"${var.name}-nodes\" AND resource.type = \"global\""
        single_instance_assignment = 1
      }
    }
  }
  lifecycle {
    precondition {
      condition     = !local.from_zero || (var.servers == 1 && var.server_runs_pods)
      error_message = "nodes_min = 0 needs servers = 1 and server_runs_pods = true: else no VM runs the applications."
    }
    precondition {
      condition     = !local.from_zero || !can(regex(local.shared_cpu, var.server_type)) && !can(regex(local.shared_cpu, var.node_type))
      error_message = "nodes_min = 0 needs a server_type and a node_type with a CPU of their own (not e2-micro, e2-small, e2-medium): on a shared one the CPU never reads as busy, and no node would come."
    }
  }
  depends_on = [google_monitoring_metric_descriptor.group_size]
}
