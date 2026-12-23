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
    condition     = [for r in azurerm_monitor_autoscale_setting.nodes.profile[0].rule : "${r.scale_action[0].direction} ${r.metric_trigger[0].metric_name} ${r.metric_trigger[0].operator} ${r.metric_trigger[0].threshold}"] == ["Increase Percentage CPU GreaterThan 60", "Decrease Percentage CPU LessThan 30", "Increase CPU Credits Remaining LessThan 1", "Decrease CPU Credits Remaining GreaterThan 2"]
    error_message = "the group's CPU and, for the default size which is burstable, its credits"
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

run "from_one_burstable_vm" {
  command = plan
  variables {
    server_runs_pods = true
    server_size      = "Standard_B1ms"
    node_size        = "Standard_B1ms"
    nodes_min        = 0
    nodes_desired    = 0
  }
  assert {
    condition     = [for r in azurerm_monitor_autoscale_setting.nodes.profile[0].rule : "${r.scale_action[0].direction} ${r.scale_action[0].type} ${r.metric_trigger[0].metric_name}"] == ["Increase ChangeCount Percentage CPU", "Decrease ChangeCount Percentage CPU", "Increase ChangeCount CPU Credits Remaining", "Decrease ChangeCount CPU Credits Remaining", "Increase ExactCount Percentage CPU", "Decrease ChangeCount Percentage CPU", "Increase ExactCount CPU Credits Remaining", "Decrease ChangeCount CPU Credits Remaining"]
    error_message = "CPU and credits, of the group and of the server"
  }
}
