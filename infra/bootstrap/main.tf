# Bootstrap module — run once, never destroy.
#
# Creates the S3 bucket that all other Terraform modules use as their remote
# backend. This module keeps its state locally (.tfstate on this machine)
# because there is no remote bucket yet when it first runs.
#
# After applying:
#   1. Copy the printed bucket name into the backend blocks in base/ and session/
#   2. Commit bootstrap/terraform.tfstate to the repo, OR keep it safe locally —
#      losing it means you can no longer manage this bucket via Terraform.
#
# To run on a new project from scratch:
#   cd infra/bootstrap
#   terraform init
#   terraform apply        # creates the bucket, prints its name
#
# This project: bucket already exists, so run terraform import instead of apply.

terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # Local backend — state lives on this machine, not in S3.
  # This is intentional: the remote bucket doesn't exist yet when bootstrap
  # first runs. Keep this file safe; losing it orphans the bucket from Terraform.
  backend "local" {
    path = "terraform.tfstate"
  }
}

provider "aws" {
  region = "eu-north-1"
}

resource "aws_s3_bucket" "state" {
  bucket = "xlrp-051820856396-eu-north-1"

  # false = Terraform won't empty the bucket before deleting it.
  # The bucket will contain state files, so a non-empty delete will fail —
  # accidental protection on top of prevent_destroy below.
  force_destroy = false

  # Hard stop — terraform destroy will refuse to delete this resource even if
  # explicitly asked. The bucket holds all Terraform state; losing it orphans
  # every managed resource.
  lifecycle {
    prevent_destroy = true
  }

  tags = {
    project = "xlrp"
  }
}

# Block all public access — state files can contain sensitive resource IDs.
resource "aws_s3_bucket_public_access_block" "state" {
  bucket = aws_s3_bucket.state.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
