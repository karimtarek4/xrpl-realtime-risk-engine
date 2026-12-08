#!/bin/bash
aws emr-serverless start-job-run \
  --application-id 00gatcsc0tg4q21d \
  --execution-role-arn arn:aws:iam::051820856396:role/xlrp-emr-job \
  --job-driver '{
    "sparkSubmit": {
      "entryPoint": "s3://xlrp-051820856396-eu-north-1/jobs/job.py",
      "sparkSubmitParameters": "--py-files s3://xlrp-051820856396-eu-north-1/jobs/dependencies.zip --jars s3://xlrp-051820856396-eu-north-1/jars/spark-sql-kafka.jar,s3://xlrp-051820856396-eu-north-1/jars/kafka-clients.jar,s3://xlrp-051820856396-eu-north-1/jars/spark-token-provider-kafka.jar,s3://xlrp-051820856396-eu-north-1/jars/commons-pool2.jar"
    }
  }' \
  --configuration-overrides '{
    "applicationConfiguration": [{
      "classification": "spark-defaults",
      "properties": {
        "spark.emr-serverless.driverEnv.APP_ENV": "prod",
        "spark.emr-serverless.driverEnv.KAFKA_BOOTSTRAP": "b-1.xlrpmsk.jxjxws.c3.kafka.eu-north-1.amazonaws.com:9092,b-2.xlrpmsk.jxjxws.c3.kafka.eu-north-1.amazonaws.com:9092",
        "spark.emr-serverless.driverEnv.CHECKPOINT_PATH": "s3://xlrp-051820856396-eu-north-1/checkpoints/2026-12-08/features_dynamo",
        "spark.emr-serverless.driverEnv.FEATURES_TABLE": "features",
        "spark.emr-serverless.driverEnv.AWS_REGION": "eu-north-1"
      }
    }],
    "monitoringConfiguration": {
      "s3MonitoringConfiguration": {
        "logUri": "s3://xlrp-051820856396-eu-north-1/logs/"
      }
    }
  }' \
  --region eu-north-1 \
  --query 'jobRunId' \
  --output text
