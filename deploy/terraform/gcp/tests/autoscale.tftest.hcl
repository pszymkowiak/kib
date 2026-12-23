# `terraform test`: what the group's scaling is made of, with a pretended Google Cloud (no
# account, no cost).
mock_provider "google" {}

variables {
  project = "test"
}

run "the_group_alone" {
  command = plan
  assert {
    condition     = google_compute_region_autoscaler.nodes.autoscaling_policy[0].cpu_utilization[0].target == 0.6 && length(google_compute_region_autoscaler.nodes.autoscaling_policy[0].metric) == 0
    error_message = "the group's own CPU, nothing else"
  }
  assert {
    condition     = length(google_project_iam_member.server_writes_metrics) == 0 && length(google_monitoring_metric_descriptor.group_size) == 0
    error_message = "no metric, nor the right to write one, that nobody reads"
  }
}

run "from_one_vm" {
  command = plan
  variables {
    name             = "my-kib"
    server_runs_pods = true
    server_type      = "e2-standard-2"
    node_type        = "e2-standard-2"
    nodes_min        = 0
    nodes_max        = 4
  }
  assert {
    condition     = google_monitoring_metric_descriptor.group_size[0].type == "custom.googleapis.com/kib/my_kib/group_size" && google_compute_region_autoscaler.nodes.autoscaling_policy[0].metric[0].name == "custom.googleapis.com/kib/my_kib/group_size" && google_monitoring_metric_descriptor.group_size[0].value_type == "INT64"
    error_message = "the metric followed is the one declared"
  }
  assert {
    condition     = google_compute_region_autoscaler.nodes.autoscaling_policy[0].min_replicas == 0 && google_compute_region_autoscaler.nodes.autoscaling_policy[0].max_replicas == 4
    error_message = "none to four"
  }
  assert {
    condition     = length(google_compute_region_autoscaler.nodes.autoscaling_policy[0].cpu_utilization) == 0 && google_compute_region_autoscaler.nodes.autoscaling_policy[0].metric[0].single_instance_assignment == 1
    error_message = "the server's number alone: with a CPU rule Google keeps one VM"
  }
  assert {
    condition     = google_compute_region_autoscaler.nodes.autoscaling_policy[0].metric[0].filter == "metric.labels.group_name = \"my-kib-nodes\" AND resource.type = \"global\""
    error_message = "the series kib-gcp-size writes"
  }
}

run "zero_needs_a_server_that_runs_pods" {
  command = plan
  variables {
    server_type = "e2-standard-2"
    node_type   = "e2-standard-2"
    nodes_min   = 0
  }
  expect_failures = [google_compute_region_autoscaler.nodes]
}

run "types_that_share_their_cpus" {
  command = plan
  variables {
    server_runs_pods = true
    server_type      = "e2-small"
    node_type        = "e2-medium"
    nodes_min        = 0
  }
  assert {
    condition     = strcontains(google_compute_instance_template.node.metadata["user-data"], "KIB_SERVER_CPUS='0.5'") && strcontains(google_compute_instance_template.node.metadata["user-data"], "KIB_NODE_CPUS='1'")
    error_message = "the server counts what they sustain, not the 2 CPUs they show"
  }
}
