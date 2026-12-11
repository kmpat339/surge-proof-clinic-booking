# E6 on AWS: a 3-AZ Raft cluster with the booking API on its nodes, load
# generators, monitoring, and the managed databases it is compared with.
# This stack is separate from the team's infra/terraform (own VPC, own state,
# own name prefix), so both can run in one account.
#
#   cd raft/deploy/terraform
#   terraform init
#   terraform apply -var allowed_cidr=$(curl -s ifconfig.me)/32
#   ../../scripts/e6/push-images.sh      # build + push the images, then:
#   terraform apply -var allowed_cidr=... -replace=module.raft  (or just reboot the nodes)
#
# See raft/README.md for the full E6 procedure.

data "aws_availability_zones" "available" {
  state = "available"
}

data "aws_caller_identity" "me" {}

data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-${var.arch}"
}

data "aws_ec2_instance_type" "raft" {
  instance_type = local.raft_type
}

locals {
  azs      = length(var.azs) == 3 ? var.azs : slice(data.aws_availability_zones.available.names, 0, 3)
  registry = "${data.aws_caller_identity.me.account_id}.dkr.ecr.${var.region}.amazonaws.com"
  images = {
    raft    = "${aws_ecr_repository.repo["raft-node"].repository_url}:${var.image_tag}"
    api     = "${aws_ecr_repository.repo["booking-api"].repository_url}:${var.image_tag}"
    loadgen = "${aws_ecr_repository.repo["loadgen"].repository_url}:${var.image_tag}"
  }
  # Leave room for the OS and (when co-located) the booking API.
  gomemlimit_mb = floor(data.aws_ec2_instance_type.raft.memory_size * local.p.gomemlimit_ratio) - (var.api_on_raft_nodes ? 512 : 0)
  instance_profile = local.create_iam ? aws_iam_instance_profile.node[0].name : var.instance_profile_name
}

# ---------------------------------------------------------------- images and results

resource "aws_ecr_repository" "repo" {
  for_each             = toset(["raft-node", "booking-api", "loadgen"])
  name                 = "${var.name}/${each.key}"
  image_tag_mutability = "MUTABLE"
  force_delete         = true
}

# The results bucket is made with the AWS CLI, not aws_s3_bucket: the provider
# reads the bucket's object-lock settings on every plan, and Learner Lab's
# account policy denies that read (s3:GetBucketObjectLockConfiguration).
# Runs where terraform runs; `destroy` empties and deletes it.
locals {
  results_bucket = "${var.name}-results-${data.aws_caller_identity.me.account_id}"
  results_arn    = "arn:aws:s3:::${local.results_bucket}"
}

resource "terraform_data" "results_bucket" {
  input = { bucket = local.results_bucket, region = var.region }
  provisioner "local-exec" {
    command = "aws s3api head-bucket --bucket ${self.input.bucket} --region ${self.input.region} || aws s3 mb s3://${self.input.bucket} --region ${self.input.region}"
  }
  provisioner "local-exec" {
    when    = destroy
    command = "aws s3 rb s3://${self.input.bucket} --force --region ${self.input.region}"
  }
}

# ---------------------------------------------------------------- IAM (not in Learner Lab)

resource "aws_iam_role" "node" {
  count = local.create_iam ? 1 : 0
  name  = "${var.name}-node"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "node" {
  for_each = local.create_iam ? toset([
    "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore",       # shell + run-command, no SSH
    "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly", # pull images
  ]) : toset([])
  role       = aws_iam_role.node[0].name
  policy_arn = each.value
}

resource "aws_iam_role_policy" "node" {
  count = local.create_iam ? 1 : 0
  name  = "e6"
  role  = aws_iam_role.node[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["dynamodb:*"], Resource = "arn:aws:dynamodb:${var.region}:${data.aws_caller_identity.me.account_id}:table/${var.name}-*" },
      { Effect = "Allow", Action = ["s3:PutObject", "s3:GetObject", "s3:ListBucket"], Resource = [local.results_arn, "${local.results_arn}/*"] },
      # raft/scripts/exp/run-exp.sh on a load generator restarts the Raft nodes
      # with experiment settings over SSM, and creates fresh DynamoDB tables.
      { Effect = "Allow", Action = ["ssm:SendCommand", "ssm:GetCommandInvocation", "ssm:ListCommandInvocations", "ec2:DescribeInstances"], Resource = "*" },
    ]
  })
}

resource "aws_iam_instance_profile" "node" {
  count = local.create_iam ? 1 : 0
  name  = "${var.name}-node"
  role  = aws_iam_role.node[0].name
}

# ---------------------------------------------------------------- modules

module "network" {
  source       = "./modules/network"
  name         = var.name
  azs          = local.azs
  allowed_cidr = var.allowed_cidr
  region       = var.region
}

module "raft" {
  source            = "./modules/raft_cluster"
  name              = var.name
  azs               = local.azs
  subnet_ids        = module.network.subnet_ids
  subnet_cidrs      = module.network.subnet_cidrs
  security_group_id = module.network.security_group_id
  ami_id            = data.aws_ssm_parameter.al2023.value
  instance_type     = local.raft_type
  instance_store    = local.instance_store
  data_volume_gb    = var.data_volume_gb
  instance_profile  = local.instance_profile
  key_name          = var.key_name
  region            = var.region
  registry          = local.registry
  raft_image        = local.images.raft
  api_image         = local.images.api
  api_on_nodes      = var.api_on_raft_nodes
  heartbeat         = var.heartbeat
  election_timeout  = var.election_timeout
  preferred_leader  = var.preferred_leader
  admin_endpoints   = var.admin_endpoints
  gomemlimit_mb     = local.gomemlimit_mb
  scheduled         = var.schedule
}

module "baselines" {
  source              = "./modules/baselines"
  name                = var.name
  subnet_ids          = module.network.subnet_ids
  security_group_id   = module.network.security_group_id
  dynamodb            = var.dynamodb
  warm_write_units    = var.dynamodb_warm_write_units
  aurora              = var.aurora
  aurora_class        = local.aurora_class
  aurora_min_acu      = var.aurora_serverless_min_acu
  aurora_max_acu      = var.aurora_serverless_max_acu
  aurora_io_optimized = local.p.aurora_io_opt
  rds                 = var.rds
  rds_class           = local.rds_class
  rds_multi_az        = local.p.rds_multi_az
}

module "loadgen" {
  source            = "./modules/loadgen"
  name              = var.name
  count_            = local.loadgen_count
  subnet_ids        = module.network.subnet_ids
  security_group_id = module.network.security_group_id
  ami_id            = data.aws_ssm_parameter.al2023.value
  instance_type     = local.loadgen_type
  instance_profile  = local.instance_profile
  key_name          = var.key_name
  region            = var.region
  registry          = local.registry
  loadgen_image     = local.images.loadgen
  raft_nodes        = module.raft.raft_nodes
  results_bucket    = terraform_data.results_bucket.output.bucket
  dynamodb_table    = module.baselines.dynamodb_table
}

module "monitoring" {
  count             = var.monitoring ? 1 : 0
  source            = "./modules/monitoring"
  name              = var.name
  subnet_id         = module.network.subnet_ids[0]
  security_group_id = module.network.security_group_id
  ami_id            = data.aws_ssm_parameter.al2023.value
  instance_type     = local.p.monitor_type
  instance_profile  = local.instance_profile
  key_name          = var.key_name
  node_ips          = values(module.raft.private_ips)
  api_on_nodes      = var.api_on_raft_nodes
}

module "schedule" {
  count        = var.schedule ? 1 : 0
  source       = "./modules/schedule"
  name         = var.name
  instance_ids = concat(module.raft.instance_ids, module.loadgen.instance_ids, var.monitoring ? [module.monitoring[0].instance_id] : [])
  role_arn     = var.scheduler_role_arn
  start_cron   = var.window_start_cron
  stop_cron    = var.window_stop_cron
}

check "schedule_role" {
  assert {
    condition     = !var.schedule || var.scheduler_role_arn != null
    error_message = "schedule = true needs scheduler_role_arn (in Learner Lab: the LabRole ARN)."
  }
}
