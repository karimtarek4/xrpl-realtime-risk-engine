# bootstrap

Creates the S3 bucket used as the Terraform remote backend for `base/` and `session/`.
Run once per AWS account. Never destroy.

## Why this exists

Terraform needs somewhere to store state before it can manage anything. That somewhere
is an S3 bucket — but the bucket itself can't be stored in a remote backend that doesn't
exist yet. Bootstrap breaks the loop: it uses a local state file to create the bucket,
then everything else points at that bucket.

## First-time setup (new project)

```bash
cd infra/bootstrap
terraform init
terraform apply
```

Copy the printed `state_bucket` value into the `backend "s3"` block in `base/versions.tf`
and `session/versions.tf`, then commit.

## This project

Bucket already exists from Phase 2 manual setup. Import it instead of applying:

```bash
cd infra/bootstrap
terraform init
terraform import aws_s3_bucket.state xlrp-051820856396-eu-north-1
terraform import aws_s3_bucket_public_access_block.state xlrp-051820856396-eu-north-1
terraform plan   # should show no changes
```

## State file

Bootstrap uses a local backend — `terraform.tfstate` lives in this directory.
Keep it safe. Losing it means Terraform can no longer manage the bucket.
Do not delete or `terraform destroy` this module.
