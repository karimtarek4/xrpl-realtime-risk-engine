# After applying, copy this value into the backend "s3" bucket argument
# in infra/base/versions.tf and infra/session/versions.tf.

output "state_bucket" {
  description = "Name of the S3 bucket used as Terraform remote backend"
  value       = aws_s3_bucket.state.id
}
