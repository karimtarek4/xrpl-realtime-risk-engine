# Pin the minimum Terraform version and the AWS provider version.
# Pinning prevents a silent breaking change if someone runs this with a newer
# version that changes default behaviour. ~> 5.0 means "5.x but not 6.x".

terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  
  # Remote state: Terraform stores its memory (which resources it manages and
  # their current IDs) as a JSON file in S3. Without this it would use a local
  # file that GitHub Actions and other machines can't see.
  #
  # key = the S3 object path for this state file.
  # base/ and session/ each get their own file so destroying session never
  # touches base resources.
  backend "s3" {
    bucket = "xlrp-051820856396-eu-north-1"
    key    = "terraform/base/terraform.tfstate"
    region = "eu-north-1"
  }
}
