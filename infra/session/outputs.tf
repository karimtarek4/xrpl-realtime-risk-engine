# Bootstrap brokers — the hostnames your services connect to when
# producing or consuming from Kafka. Printed after every terraform apply.
output "msk_bootstrap_brokers" {
  description = "MSK plaintext bootstrap broker addresses (VPC-internal, port 9092)"
  value       = aws_msk_cluster.main.bootstrap_brokers
}

output "emr_application_id" {
  description = "EMR Serverless application ID — used in the Spark job submit script"
  value       = aws_emrserverless_application.spark.id
}

output "emr_execution_role_arn" {
  description = "IAM role ARN the EMR job runs as"
  value       = data.aws_iam_role.emr_job.arn
}

output "public_subnet_a" {
  description = "Public subnet A — used for ECS task network config"
  value       = aws_subnet.public_a.id
}

output "public_subnet_b" {
  description = "Public subnet B — used for ECS task network config"
  value       = aws_subnet.public_b.id
}

output "ecs_security_group" {
  description = "ECS security group ID"
  value       = aws_security_group.ecs.id
}
