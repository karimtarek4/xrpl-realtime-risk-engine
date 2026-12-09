# Bootstrap brokers — the hostnames your services connect to when
# producing or consuming from Kafka. Printed after every terraform apply.
output "msk_bootstrap_brokers" {
  description = "MSK plaintext bootstrap broker addresses"
  value       = aws_msk_cluster.main.bootstrap_brokers
}

output "emr_application_id" {
  description = "EMR Serverless application ID — used in the Spark job submit script"
  value       = aws_emrserverless_application.spark.id
}
