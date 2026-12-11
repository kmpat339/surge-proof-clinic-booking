# Load generators, in the preferred leader's AZ first (then the others), so
# "client next to leader" is the default and the other placement is measured
# too. Each has the loadgen image and a `lg` wrapper; results go to S3.

variable "name" { type = string }
variable "count_" { type = number }
variable "subnet_ids" { type = list(string) }
variable "security_group_id" { type = string }
variable "ami_id" { type = string }
variable "instance_type" { type = string }
variable "instance_profile" { type = string }
variable "key_name" { type = string }
variable "region" { type = string }
variable "registry" { type = string }
variable "loadgen_image" { type = string }
variable "raft_nodes" { type = string }
variable "results_bucket" { type = string }
variable "dynamodb_table" { type = string }

resource "aws_instance" "lg" {
  count                       = var.count_
  ami                         = var.ami_id
  instance_type               = var.instance_type
  subnet_id                   = var.subnet_ids[count.index % length(var.subnet_ids)]
  associate_public_ip_address = true
  vpc_security_group_ids      = [var.security_group_id]
  iam_instance_profile        = var.instance_profile
  key_name                    = var.key_name

  root_block_device {
    volume_type = "gp3"
    volume_size = 30
  }

  # IMDSv2, reachable from containers (one extra hop) so they can use the
  # instance role (DynamoDB, ECR, S3).
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  # CRs removed: a Windows checkout (core.autocrlf) gives "bash\r" and the boot script never runs.
  user_data = replace(templatefile("${path.module}/../../templates/loadgen.sh.tftpl", {
    region         = var.region
    registry       = var.registry
    loadgen_image  = var.loadgen_image
    raft_nodes     = var.raft_nodes
    results_bucket = var.results_bucket
    dynamodb_table = var.dynamodb_table
    stack_name     = var.name
  }), "\r", "")
  user_data_replace_on_change = true

  tags = { Name = "${var.name}-loadgen-${count.index + 1}", Role = "loadgen" }
}

output "instance_ids" { value = aws_instance.lg[*].id }
output "private_ips" { value = aws_instance.lg[*].private_ip }
output "public_ips" { value = aws_instance.lg[*].public_ip }
