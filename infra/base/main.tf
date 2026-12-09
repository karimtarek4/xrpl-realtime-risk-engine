# AWS provider — all resources in this module are created in eu-north-1.
# Credentials come from the environment (AWS_PROFILE, ~/.aws/credentials, or
# IAM role) — never hardcoded here.

provider "aws" {
  region = "eu-north-1"
}
