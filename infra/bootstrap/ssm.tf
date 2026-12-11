# SSM Parameter Store values that downstream tooling (GitHub Actions, scripts)
# can read without needing to know the naming convention.
#
# Pattern: /<project>/<resource-key>. Everything stays under one namespace so
# an IAM policy can grant read access with a single prefix condition.

resource "aws_ssm_parameter" "s3_bucket" {
  name        = "/xlrp/s3-bucket"
  description = "Shared S3 bucket for Terraform state, Spark artifacts, EMR logs"
  type        = "String"
  value       = aws_s3_bucket.state.id

  tags = { project = "xlrp" }
}
