# SSM Parameter Store values that downstream tooling (GitHub Actions, scripts)
# can read without needing to know the naming convention.
#
# Pattern: /<project>/<resource-key>. The bucket parameter lives in
# infra/bootstrap because the bucket is created there.

resource "aws_ssm_parameter" "ecr_repository" {
  name        = "/xlrp/ecr-repository"
  description = "ECR repository name for the shared service image"
  type        = "String"
  value       = aws_ecr_repository.services.name

  tags = { project = "xlrp" }
}
