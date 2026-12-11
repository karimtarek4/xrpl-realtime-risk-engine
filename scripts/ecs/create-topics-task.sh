#!/bin/bash
# Runs create_topics.py as a one-off ECS Fargate task inside the VPC.
# MSK is in private subnets — your laptop can't reach port 9092 directly.
# This task runs inside the VPC where it can.
#
# Usage: bash scripts/ecs/create-topics-task.sh

set -euo pipefail

SUBNET_A=$(terraform -chdir=infra/session output -raw public_subnet_a)
SUBNET_B=$(terraform -chdir=infra/session output -raw public_subnet_b)
SG=$(terraform -chdir=infra/session output -raw ecs_security_group)
KAFKA_BOOTSTRAP=$(terraform -chdir=infra/session output -raw msk_bootstrap_brokers)

echo "Creating topics on $KAFKA_BOOTSTRAP..."

aws ecs run-task \
  --cluster xlrp \
  --task-definition xlrp-producer \
  --launch-type FARGATE \
  --network-configuration "awsvpcConfiguration={subnets=[$SUBNET_A,$SUBNET_B],securityGroups=[$SG],assignPublicIp=ENABLED}" \
  --overrides "{
    \"containerOverrides\": [{
      \"name\": \"producer\",
      \"command\": [\"python\", \"-m\", \"scripts.create_topics\"],
      \"environment\": [
        {\"name\": \"KAFKA_BOOTSTRAP\", \"value\": \"$KAFKA_BOOTSTRAP\"}
      ]
    }]
  }" \
  --region eu-north-1 \
  --query 'tasks[0].taskArn' \
  --output text
