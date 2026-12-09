#!/bin/bash
# Submits the Spark job to EMR Serverless.
#
# Reads live session values (EMR app ID, MSK brokers, S3 bucket) from
# session-state.env, written by "make aws-up". Nothing is hardcoded —
# all values change when the session is recreated.
#
# Usage: make aws-submit

set -euo pipefail

ENV_FILE="$(dirname "$0")/../../scripts/session-state.env"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "ERROR: scripts/session-state.env not found. Run 'make aws-up' first."
  exit 1
fi

set -a && source "$ENV_FILE" && set +a

# Checkpoint path includes today's date so each day gets a fresh start.
# Reusing an old checkpoint with a new MSK cluster causes Spark to seek
# offsets that no longer exist on the new brokers.
CHECKPOINT_PATH="s3://${S3_BUCKET}/checkpoints/$(date +%Y-%m-%d)/features_dynamo"

aws emr-serverless start-job-run \
  --application-id "$EMR_APPLICATION_ID" \
  --execution-role-arn "$EXECUTION_ROLE_ARN" \
  --job-driver "{
    \"sparkSubmit\": {
      \"entryPoint\": \"s3://${S3_BUCKET}/jobs/job.py\",
      \"sparkSubmitParameters\": \"--py-files s3://${S3_BUCKET}/jobs/dependencies.zip --jars s3://${S3_BUCKET}/jars/spark-sql-kafka.jar,s3://${S3_BUCKET}/jars/kafka-clients.jar,s3://${S3_BUCKET}/jars/spark-token-provider-kafka.jar,s3://${S3_BUCKET}/jars/commons-pool2.jar\"
    }
  }" \
  --configuration-overrides "{
    \"applicationConfiguration\": [{
      \"classification\": \"spark-defaults\",
      \"properties\": {
        \"spark.emr-serverless.driverEnv.APP_ENV\": \"prod\",
        \"spark.emr-serverless.driverEnv.KAFKA_BOOTSTRAP\": \"$KAFKA_BOOTSTRAP\",
        \"spark.emr-serverless.driverEnv.CHECKPOINT_PATH\": \"$CHECKPOINT_PATH\",
        \"spark.emr-serverless.driverEnv.FEATURES_TABLE\": \"features\",
        \"spark.emr-serverless.driverEnv.AWS_REGION\": \"$AWS_REGION\"
      }
    }],
    \"monitoringConfiguration\": {
      \"s3MonitoringConfiguration\": {
        \"logUri\": \"s3://${S3_BUCKET}/logs/\"
      }
    }
  }" \
  --region "$AWS_REGION" \
  --query 'jobRunId' \
  --output text
