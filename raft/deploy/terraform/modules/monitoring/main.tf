# Prometheus + Grafana on one small instance. Prometheus scrapes every Raft
# node's /metrics (and the booking API's, when it runs on the nodes).

variable "name" { type = string }
variable "subnet_id" { type = string }
variable "security_group_id" { type = string }
variable "ami_id" { type = string }
variable "instance_type" { type = string }
variable "instance_profile" { type = string }
variable "key_name" { type = string }
variable "node_ips" { type = list(string) }
variable "api_on_nodes" { type = bool }

resource "aws_instance" "mon" {
  ami                         = var.ami_id
  instance_type               = var.instance_type
  subnet_id                   = var.subnet_id
  associate_public_ip_address = true
  vpc_security_group_ids      = [var.security_group_id]
  iam_instance_profile        = var.instance_profile
  key_name                    = var.key_name

  root_block_device {
    volume_type = "gp3"
    volume_size = 20
  }

  # CRs removed: a Windows checkout (core.autocrlf) gives "bash\r" and the boot script never runs.
  user_data = replace(templatefile("${path.module}/../../templates/monitoring.sh.tftpl", {
    raft_targets = join(",", [for ip in var.node_ips : "'${ip}:7000'"])
    api_targets  = var.api_on_nodes ? join(",", [for ip in var.node_ips : "'${ip}:8080'"]) : ""
  }), "\r", "")
  user_data_replace_on_change = true

  tags = { Name = "${var.name}-monitoring", Role = "monitoring" }
}

output "grafana_url" { value = "http://${aws_instance.mon.public_ip}:3000" }
output "instance_id" { value = aws_instance.mon.id }
