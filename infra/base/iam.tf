# IAM roles for every component that runs on AWS.
#
# Two concepts to keep in mind:
#
#   Trust policy   — answers "which AWS service is allowed to assume this role?"
#                    Set once per role in the assume_role_policy argument.
#
#   Permission policy — answers "what is this role allowed to do?"
#                       Attached separately; one role can have many policies.
#
# ECS has two roles per service:
#   execution role — used by ECS itself to pull the image and ship logs.
#                    Same role for all three services; no custom permissions needed.
#   task role      — used by the code running inside the container.
#                    Different per service because each touches different AWS resources.

# ---------------------------------------------------------------------------
# Shared trust policy documents
# ---------------------------------------------------------------------------

# Any ECS task (all three services) can assume roles that use this trust policy.
data "aws_iam_policy_document" "ecs_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

# Only EMR Serverless can assume the EMR job role.
data "aws_iam_policy_document" "emr_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
  }
}

# ---------------------------------------------------------------------------
# ECS execution role — shared by all three services
# ---------------------------------------------------------------------------
# ECS needs this role to do two things before your code even starts:
#   1. Pull the Docker image from ECR.
#   2. Create the CloudWatch log stream and ship container stdout to it.
# AWS provides a managed policy that grants exactly these two permissions.

resource "aws_iam_role" "ecs_execution" {
  name               = "xlrp-ecs-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_trust.json

  tags = { project = "xlrp" }
}

resource "aws_iam_role_policy_attachment" "ecs_execution_managed" {
  role       = aws_iam_role.ecs_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# ---------------------------------------------------------------------------
# Producer task role
# ---------------------------------------------------------------------------
# The producer connects to XRPL over WebSocket and writes to MSK over the
# network. Neither requires IAM — MSK in plaintext mode uses security groups,
# not IAM, to control access. No permissions policy needed.

resource "aws_iam_role" "ecs_producer" {
  name               = "xlrp-ecs-producer"
  assume_role_policy = data.aws_iam_policy_document.ecs_trust.json

  tags = { project = "xlrp" }
}

# ---------------------------------------------------------------------------
# Validator task role
# ---------------------------------------------------------------------------
# The validator reads from Kafka (network-level, no IAM) and writes to the
# dedup table in DynamoDB to record every event_id it processes.

resource "aws_iam_role" "ecs_validator" {
  name               = "xlrp-ecs-validator"
  assume_role_policy = data.aws_iam_policy_document.ecs_trust.json

  tags = { project = "xlrp" }
}

data "aws_iam_policy_document" "ecs_validator" {
  statement {
    effect  = "Allow"
    actions = [
      "dynamodb:PutItem",      # write a new event_id
      "dynamodb:GetItem",      # check if event_id already exists
    ]
    resources = [aws_dynamodb_table.dedup.arn]
  }
}

resource "aws_iam_role_policy" "ecs_validator" {
  name   = "xlrp-validator-dynamo"
  role   = aws_iam_role.ecs_validator.id
  policy = data.aws_iam_policy_document.ecs_validator.json
}

# ---------------------------------------------------------------------------
# Alerter task role
# ---------------------------------------------------------------------------
# The alerter reads processed payments from Kafka (network-level) and looks up
# the velocity features from DynamoDB to decide whether to fire an alert.

resource "aws_iam_role" "ecs_alerter" {
  name               = "xlrp-ecs-alerter"
  assume_role_policy = data.aws_iam_policy_document.ecs_trust.json

  tags = { project = "xlrp" }
}

data "aws_iam_policy_document" "ecs_alerter" {
  statement {
    effect  = "Allow"
    actions = [
      "dynamodb:GetItem",   # look up features for a specific account
      "dynamodb:Scan",      # fall back to full scan if needed
      "dynamodb:UpdateItem", # stamp alerted_at after firing an alert
    ]
    resources = [aws_dynamodb_table.features.arn]
  }
}

resource "aws_iam_role_policy" "ecs_alerter" {
  name   = "xlrp-alerter-dynamo"
  role   = aws_iam_role.ecs_alerter.id
  policy = data.aws_iam_policy_document.ecs_alerter.json
}

# ---------------------------------------------------------------------------
# EMR job role
# ---------------------------------------------------------------------------
# The Spark job needs three things:
#   S3  — read the job script and jars on startup, write checkpoints and logs.
#   MSK — read payment events from Kafka (network-level, no IAM needed).
#   DynamoDB — write computed features to the features table.

resource "aws_iam_role" "emr_job" {
  name               = "xlrp-emr-job"
  assume_role_policy = data.aws_iam_policy_document.emr_trust.json

  tags = { project = "xlrp" }
}

data "aws_iam_policy_document" "emr_job" {
  # S3 — the bucket holds job scripts, jars, checkpoints, and logs.
  # The bucket ARN covers bucket-level actions (ListBucket).
  # The /* ARN covers object-level actions (Get, Put, Delete).
  statement {
    effect  = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:ListBucket",
    ]
    resources = [
      "arn:aws:s3:::xlrp-051820856396-eu-north-1",
      "arn:aws:s3:::xlrp-051820856396-eu-north-1/*",
    ]
  }

  # DynamoDB — write velocity features after each micro-batch.
  statement {
    effect  = "Allow"
    actions = [
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:BatchWriteItem",
    ]
    resources = [aws_dynamodb_table.features.arn]
  }
}

resource "aws_iam_role_policy" "emr_job" {
  name   = "xlrp-emr-s3-dynamo"
  role   = aws_iam_role.emr_job.id
  policy = data.aws_iam_policy_document.emr_job.json
}
