#!/bin/bash
set -e
REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"
aws ecr get-login-password --region eu-north-1 | docker login --username AWS --password-stdin 051820856396.dkr.ecr.eu-north-1.amazonaws.com
docker build --platform linux/amd64 -f docker/Dockerfile.python -t xrpl-engine:latest .
docker tag xrpl-engine:latest 051820856396.dkr.ecr.eu-north-1.amazonaws.com/xlrp-services:latest
docker push 051820856396.dkr.ecr.eu-north-1.amazonaws.com/xlrp-services:latest
