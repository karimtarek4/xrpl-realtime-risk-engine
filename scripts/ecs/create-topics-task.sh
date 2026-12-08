#!/bin/bash
# Runs create_topics.py as a one-off ECS task inside the VPC.
# Uses the same image as the services — scripts/ is included in the image.
aws ecs run-task --cluster xlrp --task-definition xlrp-producer:1 --launch-type FARGATE --network-configuration "awsvpcConfiguration={subnets=[subnet-0eb084d2f6c2328f9,subnet-04869334cc13c5e0a],securityGroups=[sg-0a7cbd6768b28a3bf],assignPublicIp=ENABLED}" --overrides '{"containerOverrides":[{"name":"producer","command":["sh","-c","PYTHONPATH=/app python /app/scripts/create_topics.py"],"environment":[{"name":"PYTHONPATH","value":"/app"}]}]}' --query 'tasks[0].taskArn' --output text
