# In-region load generator: Locust as a one-off Fargate task in the booking cluster,
# started by ./setup.sh loadtest. From a laptop every request carries ~30 ms of network;
# from inside us-east-1 the numbers show the system itself.
#
# Nothing runs until a test starts: the task definition, security group and log group
# are free, and the results bucket costs cents. Tasks run in the public subnets with a
# public IP, so load traffic reaches the ALB through the internet gateway instead of the
# NAT gateway (which charges per GB).

resource "aws_security_group" "this" {
  name        = "${var.name}-loadgen"
  description = "Locust load generator: outbound only"
  vpc_id      = var.vpc_id

  tags = { Name = "${var.name}-loadgen" }
}

resource "aws_vpc_security_group_egress_rule" "all" {
  security_group_id = aws_security_group.this.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
  description       = "ALB, ECR, S3, CloudWatch"
}

resource "aws_cloudwatch_log_group" "this" {
  name              = "/ecs/${var.name}-loadgen"
  retention_in_days = var.log_retention_days
}

# Results bucket. Created with the AWS CLI: in Learner Lab, Terraform's aws_s3_bucket fails
# because the lab denies one of the calls it makes when reading a bucket. Destroying this
# resource empties and removes the bucket.
resource "random_id" "bucket" {
  byte_length = 4
}

resource "terraform_data" "bucket" {
  input = { name = "${var.name}-loadtest-${random_id.bucket.hex}", region = var.region }

  provisioner "local-exec" {
    # idempotent; us-east-1 must not be given as a LocationConstraint
    interpreter = ["bash", "-c"]
    command     = <<-EOT
      aws s3api head-bucket --bucket ${self.input.name} --region ${self.input.region} 2>/dev/null && exit 0
      if [ "${self.input.region}" = us-east-1 ]; then
        aws s3api create-bucket --bucket ${self.input.name} --region us-east-1 --output json
      else
        aws s3api create-bucket --bucket ${self.input.name} --region ${self.input.region} \
          --create-bucket-configuration LocationConstraint=${self.input.region} --output json
      fi
    EOT
  }

  provisioner "local-exec" {
    when        = destroy
    interpreter = ["bash", "-c"]
    command     = "aws s3 rb s3://${self.input.name} --force --region ${self.input.region} --output json || true"
  }
}

resource "aws_ecs_task_definition" "this" {
  family                   = "${var.name}-loadgen"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = var.cpu
  memory                   = var.memory
  execution_role_arn       = var.role_arn
  task_role_arn            = var.role_arn # LabRole: writes the results to S3

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  container_definitions = jsonencode([{
    name      = "locust"
    image     = var.image
    essential = true
    # run.sh arguments come from ./setup.sh loadtest (a run-task command override)
    command = ["--help"]
    environment = [
      { name = "RESULTS_BUCKET", value = terraform_data.bucket.output.name },
      { name = "AWS_REGION", value = var.region },
      { name = "AWS_DEFAULT_REGION", value = var.region },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.this.name
        "awslogs-region"        = var.region
        "awslogs-stream-prefix" = "locust"
      }
    }
  }])
}
