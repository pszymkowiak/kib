# A kib cluster on AWS: the control plane on 1, 3 or 5 instances (Raft) behind a Network
# Load Balancer, the nodes in an Auto Scaling group that installs kib at boot. The cluster's
# CA, token and service-account key are made by the first server and kept in Secrets Manager.
# See ../../README.md.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
}

data "aws_availability_zones" "available" {
  state = "available"
}

# Ubuntu 24.04 LTS, by Canonical.
data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"]
  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }
}

data "aws_caller_identity" "me" {}
data "aws_partition" "current" {}

locals {
  tags = { "kib-cluster" = var.name }
  # One subnet: kib's pod network routes each node's pods to the node's address, which EC2
  # delivers within a subnet once the source/destination check is off (done at boot).
  subnet_cidr = cidrsubnet(var.vpc_cidr, 8, 1)
  server_ips  = [for i in range(var.servers) : cidrhost(local.subnet_cidr, 10 + i)]
  raft_peers  = var.servers > 1 ? join(",", [for i, ip in local.server_ips : "${i + 1}=${ip}:6443"]) : ""
  asg_name    = "${var.name}-nodes"
  hook_name   = "${var.name}-drain"
  secrets     = ["ca-crt", "token", "ca-key", "sa-key", "join-key"]
  common = {
    KIB_CLOUD         = "aws"
    KIB_CLUSTER       = var.name
    KIB_VERSION       = var.kib_version
    KIB_TELEMETRY     = var.telemetry
    KIB_SHA256        = var.kib_sha256
    KIB_DOWNLOAD_URL  = var.kib_download_url
    KIB_POD_NETWORK   = var.pod_network
    KIB_SERVERS       = join(",", local.server_ips)
    KIB_REGION        = var.region
    KIB_SECRET_PREFIX = "${var.name}/"
  }
  lib = file("${path.module}/../../cloud-init/lib.sh")
}

# The network: a VPC, one public subnet (instances reach GitHub and the registries without a
# NAT gateway; inbound is closed by the security groups).
resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_hostnames = true
  tags                 = merge(local.tags, { Name = var.name })
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
  tags   = local.tags
}

resource "aws_subnet" "main" {
  vpc_id                  = aws_vpc.main.id
  cidr_block              = local.subnet_cidr
  availability_zone       = data.aws_availability_zones.available.names[0]
  map_public_ip_on_launch = true
  tags                    = merge(local.tags, { Name = var.name })
}

resource "aws_route_table" "main" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
  tags = local.tags
}

resource "aws_route_table_association" "main" {
  subnet_id      = aws_subnet.main.id
  route_table_id = aws_route_table.main.id
}

resource "aws_security_group" "lb" {
  name        = "${var.name}-api-lb"
  description = "kib API load balancer"
  vpc_id      = aws_vpc.main.id
  tags        = local.tags
}

resource "aws_vpc_security_group_ingress_rule" "lb_api" {
  for_each          = toset(var.api_allowed_cidrs)
  security_group_id = aws_security_group.lb.id
  cidr_ipv4         = each.value
  from_port         = 6443
  to_port           = 6443
  ip_protocol       = "tcp"
}

resource "aws_vpc_security_group_egress_rule" "lb_api" {
  security_group_id = aws_security_group.lb.id
  cidr_ipv4         = local.subnet_cidr
  from_port         = 6443
  to_port           = 6443
  ip_protocol       = "tcp"
}

resource "aws_security_group" "cluster" {
  name        = "${var.name}-cluster"
  description = "kib servers and nodes"
  vpc_id      = aws_vpc.main.id
  tags        = local.tags
}

# Between servers and nodes: the API and Raft (6443), the nodes' log and exec server (10250),
# pods and services; from pod addresses too (not masqueraded between nodes).
resource "aws_vpc_security_group_ingress_rule" "cluster_self" {
  security_group_id            = aws_security_group.cluster.id
  referenced_security_group_id = aws_security_group.cluster.id
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_ingress_rule" "cluster_pods" {
  security_group_id = aws_security_group.cluster.id
  cidr_ipv4         = "${var.pod_network}.0.0/16"
  ip_protocol       = "-1"
}

resource "aws_vpc_security_group_ingress_rule" "cluster_api_from_lb" {
  security_group_id            = aws_security_group.cluster.id
  referenced_security_group_id = aws_security_group.lb.id
  from_port                    = 6443
  to_port                      = 6443
  ip_protocol                  = "tcp"
}

resource "aws_vpc_security_group_ingress_rule" "cluster_ssh" {
  for_each          = toset(var.ssh_allowed_cidrs)
  security_group_id = aws_security_group.cluster.id
  cidr_ipv4         = each.value
  from_port         = 22
  to_port           = 22
  ip_protocol       = "tcp"
}

resource "aws_vpc_security_group_egress_rule" "cluster_all" {
  security_group_id = aws_security_group.cluster.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

# The secrets, empty: server 1 writes their values. Deleted at once on destroy (no recovery
# window), so the same name can be applied again.
resource "aws_secretsmanager_secret" "kib" {
  for_each                = toset(local.secrets)
  name                    = "${var.name}/${each.value}"
  recovery_window_in_days = 0
  tags                    = local.tags
}

# Identities: servers read and write the secrets; nodes read the CA certificate and the
# join key only. Both turn off their own source/destination check (pod traffic).
data "aws_iam_policy_document" "assume_ec2" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "server" {
  statement {
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:PutSecretValue"]
    resources = [for s in aws_secretsmanager_secret.kib : s.arn]
  }
  statement {
    actions   = ["ec2:ModifyInstanceAttribute"]
    resources = ["arn:${data.aws_partition.current.partition}:ec2:${var.region}:${data.aws_caller_identity.me.account_id}:instance/*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/kib-cluster"
      values   = [var.name]
    }
  }
}

data "aws_iam_policy_document" "node" {
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.kib["ca-crt"].arn, aws_secretsmanager_secret.kib["join-key"].arn]
  }
  statement {
    actions   = ["ec2:ModifyInstanceAttribute"]
    resources = ["arn:${data.aws_partition.current.partition}:ec2:${var.region}:${data.aws_caller_identity.me.account_id}:instance/*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/kib-cluster"
      values   = [var.name]
    }
  }
  statement {
    actions   = ["autoscaling:CompleteLifecycleAction"]
    resources = ["arn:${data.aws_partition.current.partition}:autoscaling:${var.region}:${data.aws_caller_identity.me.account_id}:autoScalingGroup:*:autoScalingGroupName/${local.asg_name}"]
  }
}

resource "aws_iam_role" "server" {
  name               = "${var.name}-server"
  assume_role_policy = data.aws_iam_policy_document.assume_ec2.json
  tags               = local.tags
}

resource "aws_iam_role_policy" "server" {
  role   = aws_iam_role.server.id
  policy = data.aws_iam_policy_document.server.json
}

resource "aws_iam_instance_profile" "server" {
  name = "${var.name}-server"
  role = aws_iam_role.server.name
}

resource "aws_iam_role" "node" {
  name               = "${var.name}-node"
  assume_role_policy = data.aws_iam_policy_document.assume_ec2.json
  tags               = local.tags
}

resource "aws_iam_role_policy" "node" {
  role   = aws_iam_role.node.id
  policy = data.aws_iam_policy_document.node.json
}

resource "aws_iam_instance_profile" "node" {
  name = "${var.name}-node"
  role = aws_iam_role.node.name
}

resource "aws_key_pair" "ssh" {
  count      = var.ssh_public_key == "" ? 0 : 1
  key_name   = var.name
  public_key = var.ssh_public_key
}

# The API's load balancer, for clients (kubectl); nodes talk to the servers directly.
resource "aws_lb" "api" {
  name               = "${var.name}-api"
  load_balancer_type = "network"
  internal           = false
  subnets            = [aws_subnet.main.id]
  security_groups    = [aws_security_group.lb.id]
  tags               = local.tags
}

resource "aws_lb_target_group" "api" {
  name     = "${var.name}-api"
  port     = 6443
  protocol = "TCP"
  vpc_id   = aws_vpc.main.id
  health_check {
    protocol = "TCP"
    port     = "6443"
  }
  tags = local.tags
}

resource "aws_lb_listener" "api" {
  load_balancer_arn = aws_lb.api.arn
  port              = 6443
  protocol          = "TCP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}

# The control plane: fixed private addresses (the Raft members and the nodes name them).
resource "aws_instance" "server" {
  count                  = var.servers
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = var.server_type
  subnet_id              = aws_subnet.main.id
  private_ip             = local.server_ips[count.index]
  vpc_security_group_ids = [aws_security_group.cluster.id]
  iam_instance_profile   = aws_iam_instance_profile.server.name
  key_name               = var.ssh_public_key == "" ? null : aws_key_pair.ssh[0].key_name
  # IMDSv2 with one hop: pods (one hop further) cannot take the instance's role.
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  root_block_device {
    volume_size = 30
    volume_type = "gp3"
  }
  user_data = join("\n", [
    "#!/bin/bash",
    join("\n", [for k, v in merge(local.common, {
      KIB_RAFT_ID    = tostring(count.index + 1)
      KIB_RAFT_PEERS = local.raft_peers
      KIB_API_HOST   = aws_lb.api.dns_name
    }) : "${k}='${v}'"]),
    local.lib,
    file("${path.module}/../../cloud-init/server.sh"),
  ])
  tags = merge(local.tags, { Name = "${var.name}-server-${count.index + 1}" })
  # The state is on this disk: a new image or new boot script does not replace a server.
  lifecycle {
    ignore_changes = [ami, user_data]
  }
  depends_on = [aws_iam_role_policy.server, aws_route_table_association.main]
}

resource "aws_lb_target_group_attachment" "api" {
  count            = var.servers
  target_group_arn = aws_lb_target_group.api.arn
  target_id        = aws_instance.server[count.index].id
  port             = 6443
}

# The nodes: identical instances, kib installed at boot.
resource "aws_launch_template" "node" {
  name_prefix   = "${var.name}-node-"
  image_id      = data.aws_ami.ubuntu.id
  instance_type = var.node_type
  key_name      = var.ssh_public_key == "" ? null : aws_key_pair.ssh[0].key_name
  iam_instance_profile {
    arn = aws_iam_instance_profile.node.arn
  }
  network_interfaces {
    associate_public_ip_address = true
    security_groups             = [aws_security_group.cluster.id]
  }
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  block_device_mappings {
    device_name = "/dev/sda1"
    ebs {
      volume_size = 30
      volume_type = "gp3"
    }
  }
  user_data = base64encode(join("\n", [
    "#!/bin/bash",
    join("\n", [for k, v in merge(local.common, {
      KIB_ASG_NAME       = local.asg_name
      KIB_LIFECYCLE_HOOK = local.hook_name
    }) : "${k}='${v}'"]),
    local.lib,
    file("${path.module}/../../cloud-init/node.sh"),
  ]))
  tag_specifications {
    resource_type = "instance"
    tags          = merge(local.tags, { Name = "${var.name}-node" })
  }
  tags = local.tags
}

resource "aws_autoscaling_group" "nodes" {
  name                = local.asg_name
  vpc_zone_identifier = [aws_subnet.main.id]
  min_size            = var.nodes_min
  max_size            = var.nodes_max
  desired_capacity    = var.nodes_desired
  launch_template {
    id      = aws_launch_template.node.id
    version = aws_launch_template.node.latest_version
  }
  # A node going away gets up to 5 minutes to drain itself (kib-lifecycle answers sooner).
  initial_lifecycle_hook {
    name                 = local.hook_name
    lifecycle_transition = "autoscaling:EC2_INSTANCE_TERMINATING"
    default_result       = "CONTINUE"
    heartbeat_timeout    = 300
  }
  tag {
    key                 = "kib-cluster"
    value               = var.name
    propagate_at_launch = true
  }
  lifecycle {
    ignore_changes = [desired_capacity]
  }
  depends_on = [aws_instance.server, aws_iam_role_policy.node]
}

# The group's own scaling, on its average CPU: kib has no cluster autoscaler (pending pods
# do not add nodes).
resource "aws_autoscaling_policy" "cpu" {
  name                   = "${var.name}-cpu"
  autoscaling_group_name = aws_autoscaling_group.nodes.name
  policy_type            = "TargetTrackingScaling"
  target_tracking_configuration {
    predefined_metric_specification {
      predefined_metric_type = "ASGAverageCPUUtilization"
    }
    target_value = var.cpu_target
  }
}
