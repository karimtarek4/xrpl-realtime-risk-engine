#!/bin/bash
aws ecs create-service --cluster xlrp --service-name validator --task-definition xlrp-validator:1 --desired-count 1 --launch-type FARGATE --network-configuration "awsvpcConfiguration={subnets=[subnet-0eb084d2f6c2328f9,subnet-04869334cc13c5e0a],securityGroups=[sg-0a7cbd6768b28a3bf],assignPublicIp=ENABLED}" --query 'service.{Status:status,Running:runningCount,Desired:desiredCount}'
