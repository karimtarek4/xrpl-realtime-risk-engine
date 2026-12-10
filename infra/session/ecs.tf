# ECS runs Docker containers on AWS without managing servers (Fargate mode).
#
# Three resources per service:
#   task definition — blueprint: which image, how much CPU/RAM, env vars, logs
#   service         — keeps one copy of that task running; restarts on crash
#   log group       — CloudWatch destination for container stdout
#
# One shared resource:
#   cluster         — a logical boundary that groups all three services

# ---------------------------------------------------------------------------
# Image tag variable
# ---------------------------------------------------------------------------

# The image tag to deploy. Default is "latest" for local testing.
# In CI, pass the commit SHA: terraform apply -var="image_tag=abc123"
variable "image_tag" {
  description = "ECR image tag to deploy across all three services"
  type        = string
  default     = "latest"
}

# ---------------------------------------------------------------------------
# IAM role lookups
# ---------------------------------------------------------------------------

# The IAM roles live in infra/base/ (a separate Terraform module).
# We look them up by name instead of referencing them directly — this keeps
# session/ independent so it can be destroyed without touching base/.

data "aws_iam_role" "ecs_execution" { name = "xlrp-ecs-execution" }
data "aws_iam_role" "ecs_producer"  { name = "xlrp-ecs-producer" }
data "aws_iam_role" "ecs_validator" { name = "xlrp-ecs-validator" }
data "aws_iam_role" "ecs_alerter"   { name = "xlrp-ecs-alerter" }
data "aws_iam_role" "emr_job"       { name = "xlrp-emr-job" }

# Look up the ECR repository created in base/ — same pattern as IAM roles.
data "aws_ecr_repository" "services" { name = "xlrp-services" }

# ---------------------------------------------------------------------------
# Cluster
# ---------------------------------------------------------------------------

# A cluster is just a name. With Fargate there are no EC2 instances to manage —
# AWS schedules containers onto its own fleet and you never see the host.
resource "aws_ecs_cluster" "main" {
  name = "xlrp"

  tags = { project = "xlrp" }
}

# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "producer" {
  name              = "/xlrp/producer"
  retention_in_days = 7

  tags = { project = "xlrp" }
}

resource "aws_ecs_task_definition" "producer" {
  family                   = "xlrp-producer"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc" # each task gets its own network interface and private IP
  cpu                      = 256      # 0.25 vCPU
  memory                   = 512      # MB

  execution_role_arn = data.aws_iam_role.ecs_execution.arn # ECS uses this to pull image + ship logs
  task_role_arn      = data.aws_iam_role.ecs_producer.arn  # the container uses this at runtime

  container_definitions = jsonencode([{
    name    = "producer"
    image   = "${data.aws_ecr_repository.services.repository_url}:${var.image_tag}"
    command = ["python", "-m", "producers.xrpl_producer"]

    environment = [
      { name = "APP_ENV",          value = "prod" },
      { name = "AWS_REGION",       value = "eu-north-1" },
      { name = "KAFKA_BOOTSTRAP",  value = aws_msk_cluster.main.bootstrap_brokers },
      { name = "TOPIC_RAW",        value = "xrpl.raw" },
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"  = aws_cloudwatch_log_group.producer.name
        "awslogs-region" = "eu-north-1"
        "awslogs-stream-prefix" = "producer"
      }
    }
  }])

  tags = { project = "xlrp" }

  # Wait for MSK to fully stabilize before planning this task definition.
  # Without this, bootstrap_brokers_tls is "" during plan if MSK is mid-update,
  # causing a "provider produced inconsistent final plan" error at apply time.
  depends_on = [aws_msk_cluster.main]
}

resource "aws_ecs_service" "producer" {
  name            = "xlrp-producer"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.producer.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = [aws_subnet.public_a.id, aws_subnet.public_b.id]
    security_groups  = [aws_security_group.ecs.id]
    assign_public_ip = true # needed in public subnets without a NAT gateway
  }

  tags = { project = "xlrp" }
}

# ---------------------------------------------------------------------------
# Validator
# ---------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "validator" {
  name              = "/xlrp/validator"
  retention_in_days = 7

  tags = { project = "xlrp" }
}

resource "aws_ecs_task_definition" "validator" {
  family                   = "xlrp-validator"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 256
  memory                   = 512

  execution_role_arn = data.aws_iam_role.ecs_execution.arn
  task_role_arn      = data.aws_iam_role.ecs_validator.arn

  container_definitions = jsonencode([{
    name    = "validator"
    image   = "${data.aws_ecr_repository.services.repository_url}:${var.image_tag}"
    command = ["python", "-m", "consumers.validator.consumer"]

    environment = [
      { name = "APP_ENV",          value = "prod" },
      { name = "AWS_REGION",       value = "eu-north-1" },
      { name = "KAFKA_BOOTSTRAP",  value = aws_msk_cluster.main.bootstrap_brokers },
      { name = "TOPIC_RAW",        value = "xrpl.raw" },
      { name = "TOPIC_PAYMENTS",   value = "xrpl.payments" },
      { name = "TOPIC_DLQ",        value = "xrpl.dlq" },
      { name = "DEDUP_TABLE",      value = "dedup" },
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"  = aws_cloudwatch_log_group.validator.name
        "awslogs-region" = "eu-north-1"
        "awslogs-stream-prefix" = "validator"
      }
    }
  }])

  tags      = { project = "xlrp" }
  depends_on = [aws_msk_cluster.main]
}

resource "aws_ecs_service" "validator" {
  name            = "xlrp-validator"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.validator.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = [aws_subnet.public_a.id, aws_subnet.public_b.id]
    security_groups  = [aws_security_group.ecs.id]
    assign_public_ip = true
  }

  tags = { project = "xlrp" }
}

# ---------------------------------------------------------------------------
# Alerter
# ---------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "alerter" {
  name              = "/xlrp/alerter"
  retention_in_days = 7

  tags = { project = "xlrp" }
}

resource "aws_ecs_task_definition" "alerter" {
  family                   = "xlrp-alerter"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 256
  memory                   = 512

  execution_role_arn = data.aws_iam_role.ecs_execution.arn
  task_role_arn      = data.aws_iam_role.ecs_alerter.arn

  container_definitions = jsonencode([{
    name    = "alerter"
    image   = "${data.aws_ecr_repository.services.repository_url}:${var.image_tag}"
    command = ["python", "-m", "risk_engine.alerter"]

    environment = [
      { name = "APP_ENV",           value = "prod" },
      { name = "AWS_REGION",        value = "eu-north-1" },
      { name = "KAFKA_BOOTSTRAP",   value = aws_msk_cluster.main.bootstrap_brokers },
      { name = "TOPIC_PAYMENTS",    value = "xrpl.payments" },
      { name = "TOPIC_ALERTS",      value = "xrpl.alerts" },
      { name = "FEATURES_TABLE",    value = "features" },
      { name = "ALERT_RISK_LEVEL",  value = "low" },
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"  = aws_cloudwatch_log_group.alerter.name
        "awslogs-region" = "eu-north-1"
        "awslogs-stream-prefix" = "alerter"
      }
    }
  }])

  tags      = { project = "xlrp" }
  depends_on = [aws_msk_cluster.main]
}

resource "aws_ecs_service" "alerter" {
  name            = "xlrp-alerter"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.alerter.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = [aws_subnet.public_a.id, aws_subnet.public_b.id]
    security_groups  = [aws_security_group.ecs.id]
    assign_public_ip = true
  }

  tags = { project = "xlrp" }
}
