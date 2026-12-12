# Three Raft nodes, one per AZ, each with a fixed private IP (so the peer list
# never changes when an instance is replaced). The WAL lives on local NVMe
# (instance store) or on a gp3 volume, mounted at /data with noatime.

variable "name" { type = string }
variable "azs" { type = list(string) }
variable "subnet_ids" { type = list(string) }
variable "subnet_cidrs" { type = list(string) }
variable "security_group_id" { type = string }
variable "ami_id" { type = string }
variable "instance_type" { type = string }
variable "instance_store" { type = bool }
variable "data_volume_gb" { type = number }
variable "instance_profile" { type = string }
variable "key_name" { type = string }
variable "region" { type = string }
variable "registry" { type = string }
variable "raft_image" { type = string }
variable "api_image" { type = string }
variable "api_on_nodes" { type = bool }
variable "heartbeat" { type = string }
variable "election_timeout" { type = string }
variable "preferred_leader" { type = string }
variable "admin_endpoints" { type = bool }
variable "gomemlimit_mb" { type = number }
variable "scheduled" { type = bool }

locals {
  ids = [for i in range(3) : "n${i + 1}"]
  ips = { for i, id in local.ids : id => cidrhost(var.subnet_cidrs[i], 10) }

  raft_peers = join(",", [for id in local.ids : "${id}=${local.ips[id]}:7100"])
  api_peers  = join(",", [for id in local.ids : "${id}=${local.ips[id]}:7000"])
  raft_nodes = join(",", [for id in local.ids : "${local.ips[id]}:7000"])
}

# Spread placement: each node on distinct hardware (they are in different AZs
# anyway; this also covers a single-AZ ablation).
resource "aws_placement_group" "raft" {
  name     = "${var.name}-raft"
  strategy = "spread"
}

resource "aws_instance" "node" {
  for_each = { for i, id in local.ids : id => i }

  ami                         = var.ami_id
  instance_type               = var.instance_type
  subnet_id                   = var.subnet_ids[each.value]
  private_ip                  = local.ips[each.key]
  associate_public_ip_address = true
  vpc_security_group_ids      = [var.security_group_id]
  iam_instance_profile        = var.instance_profile
  key_name                    = var.key_name
  placement_group             = aws_placement_group.raft.id

  root_block_device {
    volume_type = "gp3"
    volume_size = 20
  }

  # IMDSv2, reachable from containers (one extra hop) so they can use the
  # instance role (DynamoDB, ECR, S3).
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  # The WAL on EBS when there is no instance store.
  dynamic "ebs_block_device" {
    for_each = var.instance_store ? [] : [1]
    content {
      device_name           = "/dev/sdf"
      volume_type           = "gp3"
      volume_size           = var.data_volume_gb
      iops                  = 3000 # gp3 baseline; more IOPS does not speed up fsync (group commit does)
      throughput            = 125
      delete_on_termination = true
    }
  }

  # CRs removed: a Windows checkout (core.autocrlf) gives "bash\r" and the boot script never runs.
  user_data = replace(templatefile("${path.module}/../../templates/raftnode.sh.tftpl", {
    region      = var.region
    registry    = var.registry
    raft_image  = var.raft_image
    api_image   = var.api_image
    api_on_node = var.api_on_nodes
    id          = each.key
    raft_peers  = local.raft_peers
    api_peers   = local.api_peers
    raft_nodes  = local.raft_nodes
    heartbeat   = var.heartbeat
    election    = var.election_timeout
    preferred   = var.preferred_leader
    admin       = var.admin_endpoints
    gomemlimit  = var.gomemlimit_mb
  }), "\r", "")
  user_data_replace_on_change = true

  tags = { Name = "${var.name}-${each.key}", Role = "raft-node", RaftID = each.key }

  lifecycle {
    precondition {
      # Stopping an instance wipes its instance store. If the schedule stops all
      # three nodes, every replica of the data is gone: never allow it.
      condition     = !(var.instance_store && var.scheduled)
      error_message = "schedule = true needs the WAL on EBS (wal_on_instance_store = false): stopping instances erases instance store, and stopping all three would lose every booking."
    }
  }
}

output "ids" { value = local.ids }
output "private_ips" { value = local.ips }
output "public_ips" { value = { for id, i in aws_instance.node : id => i.public_ip } }
output "instance_ids" { value = [for i in aws_instance.node : i.id] }
output "raft_nodes" {
  description = "RAFT_NODES for the booking API and loadgen (node API addresses)."
  value       = local.raft_nodes
}
output "api_endpoints" {
  description = "Booking API endpoints (when it runs on the nodes)."
  value       = var.api_on_nodes ? [for id in local.ids : "http://${local.ips[id]}:8080"] : []
}
