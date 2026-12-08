#!/bin/bash
aws ecs describe-tasks --cluster xlrp --tasks arn:aws:ecs:eu-north-1:051820856396:task/xlrp/7b7eebccc06f424dba5ed0cce630a3b0 --query 'tasks[0].{Status:lastStatus,StopCode:stopCode,StoppedReason:stoppedReason}'
