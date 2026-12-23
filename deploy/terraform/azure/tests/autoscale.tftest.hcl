# `terraform test`: what the group's scaling is made of, with a pretended Azure (no account, no cost).
mock_provider "azurerm" {
  mock_data "azurerm_client_config" {
    defaults = {
      tenant_id       = "00000000-0000-0000-0000-000000000001"
      object_id       = "00000000-0000-0000-0000-000000000002"
      subscription_id = "00000000-0000-0000-0000-000000000003"
    }
  }
}
mock_provider "random" {}

variables {
  ssh_public_key = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA test"
}

run "the_group_alone" {
  command = plan
  assert {
    condition     = length(azurerm_monitor_autoscale_setting.nodes.profile[0].rule) == 2
    error_message = "two rules, on the group's CPU"
  }
  assert {
    condition     = azurerm_monitor_autoscale_setting.nodes.profile[0].capacity[0].default == 2
    error_message = "back up to nodes_desired when the metric is missing"
  }
}

run "from_one_vm" {
  command = plan
  variables {
    server_runs_pods = true
    server_size      = "Standard_D2as_v6"
    node_size        = "Standard_D2as_v6"
    nodes_min        = 0
    nodes_desired    = 0
    nodes_max        = 4
  }
  assert {
    condition     = [for r in azurerm_monitor_autoscale_setting.nodes.profile[0].rule : "${r.scale_action[0].direction} ${r.scale_action[0].type} ${r.scale_action[0].value}"] == ["Increase ChangeCount 1", "Decrease ChangeCount 1", "Increase ExactCount 1", "Decrease ChangeCount 1"]
    error_message = "the group's two rules, then the server's"
  }
  assert {
    condition     = azurerm_monitor_autoscale_setting.nodes.profile[0].capacity[0].default == 0 && azurerm_monitor_autoscale_setting.nodes.profile[0].capacity[0].maximum == 4
    error_message = "an empty group has no metric: it must not go back up for that"
  }
  assert {
    condition     = azurerm_orchestrated_virtual_machine_scale_set.nodes.instances == 0
    error_message = "no VM beside the server at first"
  }
}

run "zero_needs_a_server_that_runs_pods" {
  command = plan
  variables {
    server_size   = "Standard_D2as_v6"
    node_size     = "Standard_D2as_v6"
    nodes_min     = 0
    nodes_desired = 0
  }
  expect_failures = [azurerm_monitor_autoscale_setting.nodes]
}

run "zero_needs_one_server" {
  command = plan
  variables {
    servers          = 3
    server_runs_pods = true
    server_size      = "Standard_D2as_v6"
    node_size        = "Standard_D2as_v6"
    nodes_min        = 0
    nodes_desired    = 0
  }
  expect_failures = [azurerm_monitor_autoscale_setting.nodes]
}

run "zero_needs_a_size_that_is_not_burstable" {
  command = plan
  variables {
    server_runs_pods = true
    node_size        = "Standard_D2as_v6"
    nodes_min        = 0
    nodes_desired    = 0
  }
  expect_failures = [azurerm_monitor_autoscale_setting.nodes]
}
