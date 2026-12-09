terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  backend "s3" {
    bucket = "xlrp-051820856396-eu-north-1"
    key    = "terraform/session/terraform.tfstate"
    region = "eu-north-1"
  }
}
