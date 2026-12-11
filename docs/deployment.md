# Deployment Runbook

How to start, verify, and tear down the XRPL risk engine on AWS.

## What runs where

```
Your laptop
├── docker build + push → ECR          (once per code change)
├── python scripts/create_topics.py    (once per session, against MSK)
└── python scripts/setup_dynamodb.py   (once ever, tables already exist)

AWS — base resources (always on, cheap)
├── ECR         xlrp-services image
├── DynamoDB    features, dedup
└── S3          spark job, checkpoints, logs

AWS — session resources (create at start, destroy at end)
├── VPC + subnets + endpoints + security groups
├── MSK         Kafka cluster (2 × kafka.t3.small)
├── ECS Fargate producer, validator, alerter (1 task each)
└── EMR Serverless speed layer (streaming Spark job)
```

## Prerequisites

- AWS CLI configured as IAM user (`aws sts get-caller-identity` returns the right account)
- Docker running
- `.env` populated (see `.env.example`)
- `pip install -r requirements-dev.txt`

---

## Session start

### 1. Build and push the image

```bash
aws ecr get-login-password --region eu-north-1 \
  | docker login --username AWS --password-stdin <account-id>.dkr.ecr.eu-north-1.amazonaws.com

docker build -f docker/Dockerfile.python -t xrpl-engine:latest .
docker tag xrpl-engine:latest <account-id>.dkr.ecr.eu-north-1.amazonaws.com/xlrp-services:latest
docker push <account-id>.dkr.ecr.eu-north-1.amazonaws.com/xlrp-services:latest
```

### 2. Package and upload the Spark job

```bash
make package-spark

aws s3 cp dist/job.py           s3://xlrp-<account-id>-eu-north-1/jobs/job.py
aws s3 cp dist/dependencies.zip s3://xlrp-<account-id>-eu-north-1/jobs/dependencies.zip
```

### 3. Create session infrastructure

```bash
# VPC, subnets, security groups, MSK — via console or Terraform (Phase 3)
# MSK takes ~15 min to provision

# Once MSK is ready, get the bootstrap endpoint:
aws kafka get-bootstrap-brokers --cluster-arn <cluster-arn>

# Create topics
KAFKA_BOOTSTRAP=<msk-bootstrap> make create-topics
```

### 4. Start ECS services

Set `APP_ENV=prod` and the following env vars in each Task Definition:

| Variable | Value |
|---|---|
| `APP_ENV` | `prod` |
| `KAFKA_BOOTSTRAP` | MSK bootstrap endpoint |
| `AWS_REGION` | `eu-north-1` |
| `FEATURES_TABLE` | `features` |
| `DEDUP_TABLE` | `dedup` |
| `ALERT_RISK_LEVEL` | `critical` |

Start services in order and verify each hop before the next:

```bash
# 1. Producer → check xrpl.raw has messages
KAFKA_BOOTSTRAP=<msk-bootstrap> python scripts/tail_topic.py xrpl.raw

# 2. Validator → check xrpl.payments and DynamoDB dedup table
KAFKA_BOOTSTRAP=<msk-bootstrap> python scripts/tail_topic.py xrpl.payments

# 3. Speed layer (see below)

# 4. Alerter → check xrpl.alerts
KAFKA_BOOTSTRAP=<msk-bootstrap> python scripts/tail_topic.py xrpl.alerts
```

### 5. Start the Spark job (EMR Serverless)

Use a **new checkpoint path per session** — old checkpoints hold offsets from the previous MSK cluster and will break the job.

```bash
SESSION_DATE=$(date +%Y-%m-%d)

aws emr-serverless start-job-run \
  --application-id <application-id> \
  --execution-role-arn arn:aws:iam::<account-id>:role/xlrp-emr-job \
  --job-driver '{
    "sparkSubmit": {
      "entryPoint": "s3://xlrp-<account-id>-eu-north-1/jobs/job.py",
      "sparkSubmitParameters": "--py-files s3://xlrp-<account-id>-eu-north-1/jobs/dependencies.zip"
    }
  }' \
  --configuration-overrides '{
    "monitoringConfiguration": {
      "s3MonitoringConfiguration": {
        "logUri": "s3://xlrp-<account-id>-eu-north-1/logs/emr/"
      }
    }
  }' \
  --environment-variables \
    APP_ENV=prod \
    KAFKA_BOOTSTRAP=<msk-bootstrap> \
    AWS_REGION=eu-north-1 \
    FEATURES_TABLE=features \
    CHECKPOINT_PATH=s3://xlrp-<account-id>-eu-north-1/checkpoints/$SESSION_DATE/features_dynamo \
    STARTING_OFFSETS=earliest \
    FAIL_ON_DATA_LOSS=true
```

Verify: rows appear in DynamoDB `features` within ~3 minutes.

---

## Verify end to end

```bash
# DynamoDB has recent feature rows
aws dynamodb scan --table-name features --max-items 3 \
  --region eu-north-1 \
  --query 'Items[*].{account:account_id.S, score:risk_score.N, level:risk_level.S}'

# Alerts topic has messages (after some high/critical accounts accumulate)
KAFKA_BOOTSTRAP=<msk-bootstrap> python scripts/tail_topic.py xrpl.alerts
```

---

## Session teardown

```bash
# 1. Cancel the EMR job
aws emr-serverless cancel-job-run \
  --application-id <application-id> \
  --job-run-id <job-run-id>

# 2. Scale ECS services to 0
aws ecs update-service --cluster xlrp --service producer --desired-count 0
aws ecs update-service --cluster xlrp --service validator --desired-count 0
aws ecs update-service --cluster xlrp --service alerter  --desired-count 0

# 3. Delete MSK cluster
aws kafka delete-cluster --cluster-arn <cluster-arn>

# 4. Delete VPC resources (security groups, subnets, internet gateway, VPC)

# 5. Check cost next day
#    Cost Explorer → filter tag project=xlrp → group by service
```

Base resources (ECR, DynamoDB, S3, IAM) stay — they cost cents per month at rest.

---

## Local dev (no AWS)

```bash
make up              # Kafka + Spark
make create-topics   # create topics
make producer        # XRPL → xrpl.raw
make validator       # xrpl.raw → xrpl.payments
make speed-layer     # xrpl.payments → DynamoDB features
make alerter         # DynamoDB features → xrpl.alerts

make kafka-payments  # tail xrpl.payments
make kafka-alerts    # tail xrpl.alerts
make stop
```
