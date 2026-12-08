#!/bin/bash
aws ecs update-service --cluster xlrp --service producer --force-new-deployment --query 'service.{Status:status,Running:runningCount}'
aws ecs update-service --cluster xlrp --service validator --force-new-deployment --query 'service.{Status:status,Running:runningCount}'
aws ecs update-service --cluster xlrp --service alerter --force-new-deployment --query 'service.{Status:status,Running:runningCount}'
