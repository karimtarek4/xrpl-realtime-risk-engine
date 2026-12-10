# SSM Parameter Store values for session-scoped resources (ECS cluster and
# services). Written on `make aws-up`, destroyed on `make aws-down`.
#
# The GitHub deploy workflow reads these to know what to force-redeploy. If
# the session is down, the parameters don't exist — the workflow catches
# that with continue-on-error and skips the redeploy step cleanly.

resource "aws_ssm_parameter" "ecs_cluster" {
  name        = "/xlrp/ecs-cluster"
  description = "ECS cluster name for the current session"
  type        = "String"
  value       = aws_ecs_cluster.main.name

  tags = { project = "xlrp" }
}

resource "aws_ssm_parameter" "ecs_services" {
  name        = "/xlrp/ecs-services"
  description = "Space-separated list of ECS services to force-redeploy"
  type        = "String"
  value       = "${aws_ecs_service.producer.name} ${aws_ecs_service.validator.name} ${aws_ecs_service.alerter.name}"

  tags = { project = "xlrp" }
}
