.PHONY: help kafka spark producer validator speed-layer stop test create-topics setup-dynamodb test-dynamodb kafka-raw kafka-payments kafka-alerts package-spark aws-up aws-down aws-push aws-deploy aws-redeploy aws-upload-jars aws-upload-spark aws-submit aws-status aws-logs

# ── AWS session ───────────────────────────────────────────────────────────────

ECR_URI = 051820856396.dkr.ecr.eu-north-1.amazonaws.com/xlrp-services

# Bring up the full AWS session: VPC, MSK, EMR, ECS.
# Writes session-state.env with the new EMR app ID and MSK brokers.
aws-up:
	terraform -chdir=infra/session init -input=false
	terraform -chdir=infra/session apply -auto-approve
	@printf "EMR_APPLICATION_ID=%s\n" "$$(terraform -chdir=infra/session output -raw emr_application_id)"    > scripts/session-state.env
	@printf "KAFKA_BOOTSTRAP=%s\n"    "$$(terraform -chdir=infra/session output -raw msk_bootstrap_brokers)" >> scripts/session-state.env
	@printf "EXECUTION_ROLE_ARN=%s\n" "$$(terraform -chdir=infra/session output -raw emr_execution_role_arn)" >> scripts/session-state.env
	@printf "AWS_ACCOUNT_ID=051820856396\n"                                                        >> scripts/session-state.env
	@printf "AWS_REGION=eu-north-1\n"                                                              >> scripts/session-state.env
	@printf "S3_BUCKET=%s\n" "$$(terraform -chdir=infra/bootstrap output -raw state_bucket)"      >> scripts/session-state.env
	@echo "session-state.env written"
	bash scripts/ecs/create-topics-task.sh

# Tear down the session. Leaves base/ (IAM, ECR, DynamoDB) untouched.
aws-down:
	@echo "Cancelling running EMR jobs..."
	@APP_ID=$$(grep EMR_APPLICATION_ID scripts/session-state.env | cut -d= -f2); \
	aws emr-serverless list-job-runs --application-id $$APP_ID --region eu-north-1 \
		--states RUNNING PENDING SCHEDULED \
		--query 'jobRuns[*].jobRunId' --output text | \
	tr '\t' '\n' | grep -v '^$$' | \
	while read JOB_ID; do \
		echo "Cancelling $$JOB_ID..."; \
		aws emr-serverless cancel-job-run --application-id $$APP_ID --job-run-id $$JOB_ID --region eu-north-1 --output none; \
	done || true
	@echo "Waiting for jobs to cancel..."
	@sleep 15
	@echo "Stopping EMR application..."
	@APP_ID=$$(grep EMR_APPLICATION_ID scripts/session-state.env | cut -d= -f2); \
	aws emr-serverless stop-application --application-id $$APP_ID --region eu-north-1 || true
	@echo "Waiting for EMR application to stop..."
	@sleep 30
	terraform -chdir=infra/session destroy -auto-approve

# Build the Docker image and push it to ECR.
# ECS pulls the new image on the next task restart.
aws-push:
	aws ecr get-login-password --region eu-north-1 | \
		docker login --username AWS --password-stdin 051820856396.dkr.ecr.eu-north-1.amazonaws.com
	docker build --platform linux/amd64 --provenance=false -f docker/Dockerfile.python -t $(ECR_URI):latest .
	docker push $(ECR_URI):latest

# Submit the Spark job to EMR. Requires session-state.env to exist (run aws-up first).
# Force ECS to pull the latest image and restart all three services.
aws-deploy: aws-push aws-upload-jars aws-upload-spark aws-redeploy

# Force ECS to pull the latest image and restart all three services.
aws-redeploy:
	aws ecs update-service --cluster xlrp --service xlrp-producer  --force-new-deployment --region eu-north-1 --output none
	aws ecs update-service --cluster xlrp --service xlrp-validator --force-new-deployment --region eu-north-1 --output none
	aws ecs update-service --cluster xlrp --service xlrp-alerter   --force-new-deployment --region eu-north-1 --output none
	@echo "Redeployment triggered for all services"

# Download Kafka jars from Maven and upload to S3.
# Only needs to run once — jars don't change unless you upgrade Kafka.
aws-upload-jars:
	mkdir -p dist/jars
	curl -L -o dist/jars/spark-sql-kafka.jar          "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar"
	curl -L -o dist/jars/kafka-clients.jar             "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar"
	curl -L -o dist/jars/spark-token-provider-kafka.jar "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/spark-token-provider-kafka-0-10_2.12-3.5.0.jar"
	curl -L -o dist/jars/commons-pool2.jar             "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"
	set -a && source scripts/session-state.env && set +a && \
		aws s3 cp dist/jars/spark-sql-kafka.jar           s3://$$S3_BUCKET/jars/spark-sql-kafka.jar && \
		aws s3 cp dist/jars/kafka-clients.jar              s3://$$S3_BUCKET/jars/kafka-clients.jar && \
		aws s3 cp dist/jars/spark-token-provider-kafka.jar s3://$$S3_BUCKET/jars/spark-token-provider-kafka.jar && \
		aws s3 cp dist/jars/commons-pool2.jar              s3://$$S3_BUCKET/jars/commons-pool2.jar
	@echo "Jars uploaded"

# Package and upload the Spark job and dependencies to S3.
# Run this after any change to the speed layer code.
aws-upload-spark:
	bash scripts/package_spark_job.sh
	set -a && source scripts/session-state.env && set +a && \
		aws s3 cp dist/job.py s3://$$S3_BUCKET/jobs/job.py && \
		aws s3 cp dist/dependencies.zip s3://$$S3_BUCKET/jobs/dependencies.zip
	@echo "Spark job uploaded"

aws-submit:
	bash scripts/ecs/submit-spark-job.sh

# Show running ECS tasks and last EMR job status.
aws-status:
	@echo "=== ECS tasks ==="
	aws ecs list-tasks --cluster xlrp --region eu-north-1 --output table
	@echo "=== EMR last job ==="
	aws emr-serverless list-job-runs \
		--application-id $$(grep EMR_APPLICATION_ID scripts/session-state.env | cut -d= -f2) \
		--region eu-north-1 \
		--query 'jobRuns[0].{state:state,id:jobRunId}' \
		--output table

# Tail the latest EMR driver stderr log from S3.
aws-logs:
	@JOB_ID=$$(aws emr-serverless list-job-runs \
		--application-id $$(grep EMR_APPLICATION_ID scripts/session-state.env | cut -d= -f2) \
		--region eu-north-1 \
		--query 'jobRuns[0].jobRunId' --output text) && \
	APP_ID=$$(grep EMR_APPLICATION_ID scripts/session-state.env | cut -d= -f2) && \
	BUCKET=$$(grep S3_BUCKET scripts/session-state.env | cut -d= -f2) && \
	aws s3 cp s3://$$BUCKET/logs/applications/$$APP_ID/jobs/$$JOB_ID/SPARK_DRIVER/stderr.gz - | gunzip

# ── Infrastructure ────────────────────────────────────────────────────────────

kafka:
	docker compose -f docker/docker-compose.yml up -d

spark:
	docker compose -f docker/docker-compose.spark.yml up -d

up: kafka spark

stop:
	docker compose -f docker/docker-compose.yml down --remove-orphans
	docker compose -f docker/docker-compose.spark.yml down --remove-orphans

# ── Services ──────────────────────────────────────────────────────────────────

producer:
	python -m producers.xrpl_producer

validator:
	python -m consumers.validator.consumer

speed-layer:
	set -a && . ./.env && set +a && bash consumers/speed_layer/submit.sh

alerter:
	set -a && . ./.env && set +a && python -m risk_engine.alerter

explore:
	bash analysis/submit_explore.sh

# ── Build ─────────────────────────────────────────────────────────────────────

package-spark:
	bash scripts/package_spark_job.sh

# ── Setup ─────────────────────────────────────────────────────────────────────

create-topics:
	bash scripts/ecs/create-topics-task.sh

setup-dynamodb:
	PYTHONPATH=. python scripts/setup_dynamodb.py

# ── Tests ─────────────────────────────────────────────────────────────────────

test:
	pytest

test-dynamodb:
	PYTHONPATH=. python scripts/test_dynamodb.py

# ── Inspection ────────────────────────────────────────────────────────────────

kafka-raw:
	PYTHONPATH=. python scripts/tail_topic.py xrpl.raw

kafka-payments:
	PYTHONPATH=. python scripts/tail_topic.py xrpl.payments

kafka-alerts:
	PYTHONPATH=. python scripts/tail_topic.py xrpl.alerts

# ── Help ──────────────────────────────────────────────────────────────────────

help:
	@echo ""
	@echo "  AWS session"
	@echo "  make aws-up       Provision VPC, MSK, EMR, ECS + write session-state.env"
	@echo "  make aws-down     Tear down session (leaves IAM, ECR, DynamoDB)"
	@echo "  make aws-push     Build Docker image and push to ECR"
	@echo "  make aws-submit   Submit Spark job to EMR"
	@echo "  make aws-status   Show running ECS tasks and last EMR job"
	@echo ""
	@echo "  Local"
	@echo "  make up           Start Kafka + Spark"
	@echo "  make kafka        Start Kafka only"
	@echo "  make spark        Start Spark only"
	@echo "  make stop         Stop all containers"
	@echo ""
	@echo "  make producer     Run XRPL → Kafka producer"
	@echo "  make validator    Run validator consumer"
	@echo "  make speed-layer  Submit PySpark speed layer job"
	@echo "  make explore      Run payments distribution analysis"
	@echo "  make alerter      Run risk alerter (scans DynamoDB, publishes to xrpl.alerts)"
	@echo ""
	@echo "  make create-topics  Create Kafka topics (local or MSK)"
	@echo "  make setup-dynamodb Create DynamoDB tables"
	@echo ""
	@echo "  make kafka-raw      Tail xrpl.raw from beginning"
	@echo "  make kafka-payments Tail xrpl.payments from beginning"
	@echo "  make kafka-alerts   Tail xrpl.alerts from beginning"
	@echo ""
	@echo "  make test           Run full test suite (pytest)"
	@echo "  make test-dynamodb  Test AWS DynamoDB connection"
	@echo ""
