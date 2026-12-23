# A kib cluster on Azure: the control plane on 1, 3 or 5 VMs (Raft) behind a Standard Load
# Balancer, the nodes in a Virtual Machine Scale Set (Flexible orchestration) that installs
# kib at boot. The cluster's CA, token and service-account key are made by the first server
# and kept in two Key Vaults (what nodes read, and what only servers read).
# See ../../README.md.

terraform {
  required_version = ">= 1.5"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

# The subscription: ARM_SUBSCRIPTION_ID, or `az account show`.
provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = true
    }
  }
}

data "azurerm_client_config" "me" {}

# Key Vault names are global: a suffix of the cluster's own.
resource "random_string" "suffix" {
  length  = 6
  upper   = false
  special = false
}

locals {
  subnet_cidr = cidrsubnet(var.vnet_cidr, 8, 1)
  server_ips  = [for i in range(var.servers) : cidrhost(local.subnet_cidr, 10 + i)]
  raft_peers  = var.servers > 1 ? join(",", [for i, ip in local.server_ips : "${i + 1}=${ip}:6443"]) : ""
  vault_node  = "${var.name}-nd-${random_string.suffix.result}"
  vault_cp    = "${var.name}-cp-${random_string.suffix.result}"
  pod_cidr    = "${var.pod_network}.0.0/16"
  common = {
    KIB_CLOUD          = "azure"
    KIB_CLUSTER        = var.name
    KIB_VERSION        = var.kib_version
    KIB_TELEMETRY      = var.telemetry
    KIB_SERVER_PODS    = var.server_runs_pods ? "on" : "off"
    KIB_SHA256         = var.kib_sha256
    KIB_DOWNLOAD_URL   = var.kib_download_url
    KIB_POD_NETWORK    = var.pod_network
    KIB_SERVERS        = join(",", local.server_ips)
    KIB_VAULT_NODE     = local.vault_node
    KIB_VAULT_SERVER   = local.vault_cp
    KIB_ROUTE_TABLE_ID = azurerm_route_table.pods.id
  }
  lib = file("${path.module}/../../cloud-init/lib.sh")
  image = {
    publisher = "Canonical"
    offer     = "ubuntu-24_04-lts"
    sku       = "server"
    version   = "latest"
  }
}

resource "azurerm_resource_group" "main" {
  name     = var.name
  location = var.location
}

# The network: one VNet and subnet; no public address on the VMs (outbound through the load
# balancer's outbound rule), inbound closed but for the API from api_allowed_cidrs.
resource "azurerm_virtual_network" "main" {
  name                = var.name
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  address_space       = [var.vnet_cidr]
}

resource "azurerm_subnet" "main" {
  name                 = "cluster"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = [local.subnet_cidr]
}

resource "azurerm_network_security_group" "main" {
  name                = var.name
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location

  # Pod addresses are not masqueraded between nodes; the VNet rule does not cover them.
  security_rule {
    name                       = "pods"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "*"
    source_address_prefix      = local.pod_cidr
    source_port_range          = "*"
    destination_address_prefix = "*"
    destination_port_range     = "*"
  }

  dynamic "security_rule" {
    for_each = length(var.api_allowed_cidrs) > 0 ? [1] : []
    content {
      name                       = "api"
      priority                   = 110
      direction                  = "Inbound"
      access                     = "Allow"
      protocol                   = "Tcp"
      source_address_prefixes    = var.api_allowed_cidrs
      source_port_range          = "*"
      destination_address_prefix = "*"
      destination_port_range     = "6443"
    }
  }
}

resource "azurerm_subnet_network_security_group_association" "main" {
  subnet_id                 = azurerm_subnet.main.id
  network_security_group_id = azurerm_network_security_group.main.id
}

# kib's pod network routes a node's pods to the node's address; Azure's network routes by
# destination only, so each node adds its pod range here at boot (kib-route) and removes it
# when it leaves. Terraform does not manage these routes.
resource "azurerm_route_table" "pods" {
  name                = "${var.name}-pods"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  lifecycle {
    ignore_changes = [route]
  }
}

resource "azurerm_subnet_route_table_association" "main" {
  subnet_id      = azurerm_subnet.main.id
  route_table_id = azurerm_route_table.pods.id
}

# The load balancer: the API (6443) to the servers, and the outbound address of every VM.
resource "azurerm_public_ip" "lb" {
  name                = "${var.name}-lb"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  allocation_method   = "Static"
  sku                 = "Standard"
}

resource "azurerm_lb" "main" {
  name                = var.name
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "Standard"
  frontend_ip_configuration {
    name                 = "public"
    public_ip_address_id = azurerm_public_ip.lb.id
  }
}

resource "azurerm_lb_backend_address_pool" "api" {
  name            = "api"
  loadbalancer_id = azurerm_lb.main.id
}

resource "azurerm_lb_backend_address_pool" "outbound" {
  name            = "outbound"
  loadbalancer_id = azurerm_lb.main.id
}

resource "azurerm_lb_probe" "api" {
  name            = "api"
  loadbalancer_id = azurerm_lb.main.id
  protocol        = "Tcp"
  port            = 6443
}

resource "azurerm_lb_rule" "api" {
  name                           = "api"
  loadbalancer_id                = azurerm_lb.main.id
  protocol                       = "Tcp"
  frontend_port                  = 6443
  backend_port                   = 6443
  frontend_ip_configuration_name = "public"
  backend_address_pool_ids       = [azurerm_lb_backend_address_pool.api.id]
  probe_id                       = azurerm_lb_probe.api.id
  disable_outbound_snat          = true
}

resource "azurerm_lb_outbound_rule" "all" {
  name                    = "outbound"
  loadbalancer_id         = azurerm_lb.main.id
  protocol                = "All"
  backend_address_pool_id = azurerm_lb_backend_address_pool.outbound.id
  frontend_ip_configuration {
    name = "public"
  }
}

# Identities and vaults: servers write both vaults; nodes read the node vault only (the CA
# certificate and the join key), so a node reads neither the administrator's token nor the
# CA's key.
resource "azurerm_user_assigned_identity" "server" {
  name                = "${var.name}-server"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
}

resource "azurerm_user_assigned_identity" "node" {
  name                = "${var.name}-node"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
}

resource "azurerm_key_vault" "node" {
  name                       = local.vault_node
  resource_group_name        = azurerm_resource_group.main.name
  location                   = azurerm_resource_group.main.location
  tenant_id                  = data.azurerm_client_config.me.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  soft_delete_retention_days = 7
  purge_protection_enabled   = false
}

resource "azurerm_key_vault" "cp" {
  name                       = local.vault_cp
  resource_group_name        = azurerm_resource_group.main.name
  location                   = azurerm_resource_group.main.location
  tenant_id                  = data.azurerm_client_config.me.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  soft_delete_retention_days = 7
  purge_protection_enabled   = false
}

resource "azurerm_role_assignment" "server_vaults" {
  for_each             = { node = azurerm_key_vault.node.id, cp = azurerm_key_vault.cp.id }
  scope                = each.value
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = azurerm_user_assigned_identity.server.principal_id
}

resource "azurerm_role_assignment" "node_vault" {
  scope                = azurerm_key_vault.node.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.node.principal_id
}

# You, to read the CA (node vault) and the token (server vault) for kubectl (kubeconfig.sh).
resource "azurerm_role_assignment" "me_vault" {
  for_each             = { node = azurerm_key_vault.node.id, cp = azurerm_key_vault.cp.id }
  scope                = each.value
  role_definition_name = "Key Vault Secrets User"
  principal_id         = data.azurerm_client_config.me.object_id
}

resource "azurerm_role_assignment" "routes" {
  for_each             = { server = azurerm_user_assigned_identity.server.principal_id, node = azurerm_user_assigned_identity.node.principal_id }
  scope                = azurerm_route_table.pods.id
  role_definition_name = "Network Contributor"
  principal_id         = each.value
}

# The servers see which machines exist, to delete the Nodes of those that are gone (kib-azure-nodes).
resource "azurerm_role_assignment" "server_reads" {
  scope                = azurerm_resource_group.main.id
  role_definition_name = "Reader"
  principal_id         = azurerm_user_assigned_identity.server.principal_id
}

# The control plane: fixed private addresses (the Raft members and the nodes name them).
resource "azurerm_network_interface" "server" {
  count                 = var.servers
  name                  = "${var.name}-server-${count.index + 1}"
  resource_group_name   = azurerm_resource_group.main.name
  location              = azurerm_resource_group.main.location
  ip_forwarding_enabled = true
  ip_configuration {
    name                          = "internal"
    subnet_id                     = azurerm_subnet.main.id
    private_ip_address_allocation = "Static"
    private_ip_address            = local.server_ips[count.index]
  }
}

resource "azurerm_network_interface_backend_address_pool_association" "server" {
  for_each                = { for p in setproduct(range(var.servers), ["api", "outbound"]) : "${p[0]}-${p[1]}" => p }
  network_interface_id    = azurerm_network_interface.server[each.value[0]].id
  ip_configuration_name   = "internal"
  backend_address_pool_id = each.value[1] == "api" ? azurerm_lb_backend_address_pool.api.id : azurerm_lb_backend_address_pool.outbound.id
}

resource "azurerm_linux_virtual_machine" "server" {
  count                 = var.servers
  name                  = "${var.name}-server-${count.index + 1}"
  resource_group_name   = azurerm_resource_group.main.name
  location              = azurerm_resource_group.main.location
  size                  = var.server_size
  admin_username        = "azureuser"
  network_interface_ids = [azurerm_network_interface.server[count.index].id]
  admin_ssh_key {
    username   = "azureuser"
    public_key = var.ssh_public_key
  }
  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.server.id]
  }
  os_disk {
    caching              = "ReadWrite"
    storage_account_type = "Premium_LRS"
    disk_size_gb         = 30
  }
  source_image_reference {
    publisher = local.image.publisher
    offer     = local.image.offer
    sku       = local.image.sku
    version   = local.image.version
  }
  custom_data = base64encode(join("\n", [
    "#!/bin/bash",
    join("\n", [for k, v in merge(local.common, {
      KIB_RAFT_ID         = tostring(count.index + 1)
      KIB_RAFT_PEERS      = local.raft_peers
      KIB_API_HOST        = azurerm_public_ip.lb.ip_address
      KIB_AZURE_CLIENT_ID = azurerm_user_assigned_identity.server.client_id
    }) : "${k}='${v}'"]),
    local.lib,
    file("${path.module}/../../cloud-init/server.sh"),
  ]))
  # The state is on this disk: a new boot script does not replace a server.
  lifecycle {
    ignore_changes = [custom_data]
  }
  depends_on = [
    azurerm_role_assignment.server_vaults,
    azurerm_role_assignment.routes,
    azurerm_lb_outbound_rule.all,
    azurerm_network_interface_backend_address_pool_association.server,
    azurerm_subnet_route_table_association.main,
    azurerm_subnet_network_security_group_association.main,
  ]
}

# The nodes: a Flexible scale set of identical VMs, kib installed at boot.
resource "azurerm_orchestrated_virtual_machine_scale_set" "nodes" {
  name                        = "${var.name}-nodes"
  resource_group_name         = azurerm_resource_group.main.name
  location                    = azurerm_resource_group.main.location
  sku_name                    = var.node_size
  instances                   = var.nodes_desired
  platform_fault_domain_count = 1
  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.node.id]
  }
  os_profile {
    custom_data = base64encode(join("\n", [
      "#!/bin/bash",
      join("\n", [for k, v in merge(local.common, {
        KIB_AZURE_CLIENT_ID = azurerm_user_assigned_identity.node.client_id
      }) : "${k}='${v}'"]),
      local.lib,
      file("${path.module}/../../cloud-init/node.sh"),
    ]))
    linux_configuration {
      admin_username                  = "azureuser"
      computer_name_prefix            = "${var.name}-node-"
      disable_password_authentication = true
      admin_ssh_key {
        username   = "azureuser"
        public_key = var.ssh_public_key
      }
    }
  }
  network_interface {
    name                 = "nic"
    primary              = true
    enable_ip_forwarding = true
    ip_configuration {
      name                                   = "internal"
      primary                                = true
      subnet_id                              = azurerm_subnet.main.id
      load_balancer_backend_address_pool_ids = [azurerm_lb_backend_address_pool.outbound.id]
    }
  }
  os_disk {
    caching              = "ReadWrite"
    storage_account_type = "Premium_LRS"
    disk_size_gb         = 30
  }
  source_image_reference {
    publisher = local.image.publisher
    offer     = local.image.offer
    sku       = local.image.sku
    version   = local.image.version
  }
  # A VM the scale set deletes should get a Terminate scheduled event first, on which
  # kib-azure-events drains the node and acknowledges it (5 minutes at most). None came in our
  # tests (../../README.md): kib-azure-nodes, on the servers, does without.
  termination_notification {
    enabled = true
    timeout = "PT5M"
  }
  lifecycle {
    ignore_changes = [instances]
  }
  depends_on = [
    azurerm_role_assignment.node_vault,
    azurerm_role_assignment.routes,
    azurerm_lb_outbound_rule.all,
    azurerm_linux_virtual_machine.server,
  ]
}

# Azure adds and removes the nodes, on a metric: kib has no cluster autoscaler (pending pods do
# not add nodes). It adds one when any "Increase" rule holds, and removes one when all the
# "Decrease" rules do. A group without a VM has no CPU to read: with nodes_min = 0 the server's
# brings the first node ("ExactCount": up to 1, never down to it), the group's the next ones,
# and both have to be low for a node to go, as its pods go back to what is left.
#
# A burstable size (Standard_B) out of credits is held at a fifth or so of its CPU: it would read
# as idle when it is busiest. So its credits count too: none left adds a node as a busy CPU does,
# and none goes before there are some again.
locals {
  from_zero = var.nodes_min == 0
  watched = concat(
    [{ of = azurerm_orchestrated_virtual_machine_scale_set.nodes.id, size = var.node_size, up = "ChangeCount" }],
    local.from_zero ? [{ of = azurerm_linux_virtual_machine.server[0].id, size = var.server_size, up = "ExactCount" }] : [],
  )
  scaling = flatten([for w in local.watched : concat(
    [
      { of = w.of, direction = "Increase", type = w.up, metric = "Percentage CPU", operator = "GreaterThan", threshold = var.cpu_target },
      { of = w.of, direction = "Decrease", type = "ChangeCount", metric = "Percentage CPU", operator = "LessThan", threshold = floor(var.cpu_target / 2) },
    ],
    startswith(w.size, "Standard_B") ? [
      { of = w.of, direction = "Increase", type = w.up, metric = "CPU Credits Remaining", operator = "LessThan", threshold = 1 },
      { of = w.of, direction = "Decrease", type = "ChangeCount", metric = "CPU Credits Remaining", operator = "GreaterThan", threshold = 2 },
    ] : [],
  )])
}

resource "azurerm_monitor_autoscale_setting" "nodes" {
  name                = "${var.name}-nodes"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  target_resource_id  = azurerm_orchestrated_virtual_machine_scale_set.nodes.id
  profile {
    name = "cpu"
    capacity {
      # What Azure goes back up to when it cannot read a metric: an empty group has none.
      default = local.from_zero ? 0 : var.nodes_desired
      minimum = var.nodes_min
      maximum = var.nodes_max
    }
    dynamic "rule" {
      for_each = local.scaling
      content {
        metric_trigger {
          metric_name        = rule.value.metric
          metric_resource_id = rule.value.of
          time_grain         = "PT1M"
          statistic          = "Average"
          time_window        = rule.value.direction == "Increase" ? "PT5M" : "PT10M"
          time_aggregation   = "Average"
          operator           = rule.value.operator
          threshold          = rule.value.threshold
        }
        scale_action {
          direction = rule.value.direction
          type      = rule.value.type
          value     = 1
          cooldown  = rule.value.direction == "Increase" ? "PT5M" : "PT10M"
        }
      }
    }
  }
  lifecycle {
    precondition {
      condition     = !local.from_zero || (var.servers == 1 && var.server_runs_pods)
      error_message = "nodes_min = 0 needs servers = 1 and server_runs_pods = true: else no VM runs the applications, and no single CPU says when to add one."
    }
  }
}
