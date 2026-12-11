# AWS Manual Setup — Command Reference

Every command executed to deploy the XRPL risk engine by hand.
All of this will be automated in Terraform (Phase 3).

---

## Account & CLI

```bash
# Verify you are using the IAM user, not root
aws sts get-caller-identity
```

---

## Phase 2c — Base Resources

Base resources are created once and kept between sessions. They cost cents per month at rest.

### S3 Bucket

Stores the Spark job, checkpoints, and EMR logs.

```bash
# Create the bucket
aws s3api create-bucket \
  --bucket xlrp-051820856396-eu-north-1 \
  --region eu-north-1 \
  --create-bucket-configuration LocationConstraint=eu-north-1

# Block all public access
aws s3api put-public-access-block \
  --bucket xlrp-051820856396-eu-north-1 \
  --public-access-block-configuration \
    "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

# Tag it
aws s3api put-bucket-tagging \
  --bucket xlrp-051820856396-eu-north-1 \
  --tagging '{"TagSet":[{"Key":"project","Value":"xlrp"}]}'

# Verify
aws s3 ls s3://xlrp-051820856396-eu-north-1/
```

---

### ECR Repository

Private Docker image registry. ECS pulls the image from here.

```bash
# Create the repository
aws ecr create-repository \
  --repository-name xlrp-services \
  --region eu-north-1 \
  --tags Key=project,Value=xlrp

# Authenticate local Docker to ECR (valid 12 hours)
aws ecr get-login-password --region eu-north-1 \
  | docker login --username AWS --password-stdin \
    051820856396.dkr.ecr.eu-north-1.amazonaws.com

# Build, tag, and push the image
docker build -f docker/Dockerfile.python -t xrpl-engine:latest .
docker tag xrpl-engine:latest \
  051820856396.dkr.ecr.eu-north-1.amazonaws.com/xlrp-services:latest
docker push \
  051820856396.dkr.ecr.eu-north-1.amazonaws.com/xlrp-services:latest

# Verify
aws ecr describe-images --repository-name xlrp-services --region eu-north-1
```

---

### IAM Roles

Three roles, each with a trust policy (who can assume it) and a permissions policy (what it can do).

#### Role 1: `xlrp-ecs-execution`
Used by the ECS agent to pull images from ECR and write logs to CloudWatch.

```bash
# Create the role
aws iam create-role \
  --role-name xlrp-ecs-execution \
  --assume-role-policy-document file://scripts/iam/ecs-trust-policy.json \
  --tags Key=project,Value=xlrp

# Attach AWS managed policy (ECR pull + CloudWatch logs)
aws iam attach-role-policy \
  --role-name xlrp-ecs-execution \
  --policy-arn arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy

# Verify
aws iam get-role --role-name xlrp-ecs-execution --query 'Role.Arn'
```

#### Role 2: `xlrp-ecs-task`
Used by application code inside ECS containers to talk to DynamoDB.

```bash
# Create the role
aws iam create-role \
  --role-name xlrp-ecs-task \
  --assume-role-policy-document file://scripts/iam/ecs-trust-policy.json \
  --tags Key=project,Value=xlrp

# Attach scoped DynamoDB policy
aws iam put-role-policy \
  --role-name xlrp-ecs-task \
  --policy-name DynamoDBAccess \
  --policy-document file://scripts/iam/dynamo-policy.json

# Verify
aws iam get-role --role-name xlrp-ecs-task --query 'Role.Arn'
```

#### Role 3: `xlrp-emr-job`
Used by the Spark job on EMR to read from S3 and write to DynamoDB.

```bash
# Create the role
aws iam create-role \
  --role-name xlrp-emr-job \
  --assume-role-policy-document file://scripts/iam/emr-trust-policy.json \
  --tags Key=project,Value=xlrp

# Attach S3 + DynamoDB policy
aws iam put-role-policy \
  --role-name xlrp-emr-job \
  --policy-name EMRJobAccess \
  --policy-document file://scripts/iam/emr-policy.json

# Verify all roles
aws iam list-roles \
  --query 'Roles[?starts_with(RoleName, `xlrp`)].{Name:RoleName,Arn:Arn}' \
  --output table
```

---

## Phase 2d — Network

Session resources — create at the start of each session, destroy at the end.

### VPC

```bash
# Create the VPC (IP range: 10.0.0.0 - 10.0.255.255)
aws ec2 create-vpc \
  --cidr-block 10.0.0.0/16 \
  --region eu-north-1 \
  --tag-specifications \
    'ResourceType=vpc,Tags=[{Key=Name,Value=xlrp-vpc},{Key=project,Value=xlrp}]' \
  --query 'Vpc.VpcId' --output text
# → vpc-084f63e6bd29ef253
```

### Subnets

Two subnets in two availability zones — required by MSK.

```bash
# Subnet 1 — eu-north-1a (10.0.1.0 - 10.0.1.255)
aws ec2 create-subnet \
  --vpc-id vpc-084f63e6bd29ef253 \
  --cidr-block 10.0.1.0/24 \
  --availability-zone eu-north-1a \
  --tag-specifications \
    'ResourceType=subnet,Tags=[{Key=Name,Value=xlrp-subnet-1},{Key=project,Value=xlrp}]' \
  --query 'Subnet.SubnetId' --output text
# → subnet-0eb084d2f6c2328f9

# Subnet 2 — eu-north-1b (10.0.2.0 - 10.0.2.255)
aws ec2 create-subnet \
  --vpc-id vpc-084f63e6bd29ef253 \
  --cidr-block 10.0.2.0/24 \
  --availability-zone eu-north-1b \
  --tag-specifications \
    'ResourceType=subnet,Tags=[{Key=Name,Value=xlrp-subnet-2},{Key=project,Value=xlrp}]' \
  --query 'Subnet.SubnetId' --output text
# → subnet-04869334cc13c5e0a
```

### Internet Gateway

The door between the VPC and the public internet. ECS tasks need it to reach XRPL and ECR.

```bash
# Create
aws ec2 create-internet-gateway \
  --tag-specifications \
    'ResourceType=internet-gateway,Tags=[{Key=Name,Value=xlrp-igw},{Key=project,Value=xlrp}]' \
  --query 'InternetGateway.InternetGatewayId' --output text
# → igw-0a65f6030421b6e37

# Attach to VPC
aws ec2 attach-internet-gateway \
  --internet-gateway-id igw-0a65f6030421b6e37 \
  --vpc-id vpc-084f63e6bd29ef253
```

### Route Table

Tells the VPC where to send outbound traffic — all traffic goes through the internet gateway.

```bash
# Create
aws ec2 create-route-table \
  --vpc-id vpc-084f63e6bd29ef253 \
  --tag-specifications \
    'ResourceType=route-table,Tags=[{Key=Name,Value=xlrp-rt},{Key=project,Value=xlrp}]' \
  --query 'RouteTable.RouteTableId' --output text
# → rtb-0b09f0aba12405a59

# Add route: all outbound traffic → internet gateway
aws ec2 create-route \
  --route-table-id rtb-0b09f0aba12405a59 \
  --destination-cidr-block 0.0.0.0/0 \
  --gateway-id igw-0a65f6030421b6e37

# Associate with both subnets
aws ec2 associate-route-table \
  --route-table-id rtb-0b09f0aba12405a59 \
  --subnet-id subnet-0eb084d2f6c2328f9

aws ec2 associate-route-table \
  --route-table-id rtb-0b09f0aba12405a59 \
  --subnet-id subnet-04869334cc13c5e0a

# Enable auto-assign public IPs (ECS tasks need a public IP to reach XRPL + ECR)
aws ec2 modify-subnet-attribute \
  --subnet-id subnet-0eb084d2f6c2328f9 \
  --map-public-ip-on-launch

aws ec2 modify-subnet-attribute \
  --subnet-id subnet-04869334cc13c5e0a \
  --map-public-ip-on-launch
```

### Security Groups

Three groups — one per resource type. `xlrp-msk` only accepts Kafka traffic from the other two.

```bash
# ECS tasks (producer, validator, alerter)
aws ec2 create-security-group \
  --group-name xlrp-services \
  --description "XRPL ECS services" \
  --vpc-id vpc-084f63e6bd29ef253 \
  --query 'GroupId' --output text
# → sg-0a7cbd6768b28a3bf

# EMR Serverless (Spark job)
aws ec2 create-security-group \
  --group-name xlrp-emr \
  --description "XRPL EMR Serverless" \
  --vpc-id vpc-084f63e6bd29ef253 \
  --query 'GroupId' --output text
# → sg-0bb2804f0f17ca049

# MSK brokers
aws ec2 create-security-group \
  --group-name xlrp-msk \
  --description "XRPL MSK brokers" \
  --vpc-id vpc-084f63e6bd29ef253 \
  --query 'GroupId' --output text
# → sg-08473d95d69c0cc86

# Allow port 9092 into MSK from ECS tasks
aws ec2 authorize-security-group-ingress \
  --group-id sg-08473d95d69c0cc86 \
  --protocol tcp \
  --port 9092 \
  --source-group sg-0a7cbd6768b28a3bf

# Allow port 9092 into MSK from EMR
aws ec2 authorize-security-group-ingress \
  --group-id sg-08473d95d69c0cc86 \
  --protocol tcp \
  --port 9092 \
  --source-group sg-0bb2804f0f17ca049
```

---

## Phase 2e — MSK

```bash
# Create the cluster (~15 min to become ACTIVE)
aws kafka create-cluster \
  --cluster-name xlrp-msk \
  --kafka-version 3.9.x \
  --number-of-broker-nodes 2 \
  --broker-node-group-info file://scripts/msk-broker-config.json \
  --encryption-info '{"EncryptionInTransit":{"ClientBroker":"PLAINTEXT","InCluster":false}}' \
  --region eu-north-1 \
  --query 'ClusterArn' --output text
# → arn:aws:kafka:eu-north-1:051820856396:cluster/xlrp-msk/dc00d589-...

# Check status (run until ACTIVE)
aws kafka describe-cluster \
  --cluster-arn <cluster-arn> \
  --query 'ClusterInfo.State' --output text

# Get bootstrap endpoint (run after ACTIVE)
aws kafka get-bootstrap-brokers \
  --cluster-arn <cluster-arn> \
  --query 'BootstrapBrokerString' --output text

# Create topics
KAFKA_BOOTSTRAP=<bootstrap-endpoint> make create-topics
```

---

## Phase 2f — ECS Services

### ECS Cluster

```bash
aws ecs create-cluster \
  --cluster-name xlrp \
  --region eu-north-1 \
  --tags key=project,value=xlrp \
  --query 'cluster.clusterArn' --output text
# → arn:aws:ecs:eu-north-1:051820856396:cluster/xlrp
```

### Task Definitions

`KAFKA_BOOTSTRAP` is already set to the real MSK endpoint in the JSON files. Register all three:

```bash
aws ecs register-task-definition \
  --cli-input-json file://scripts/ecs/task-def-producer.json \
  --query 'taskDefinition.taskDefinitionArn' --output text

aws ecs register-task-definition \
  --cli-input-json file://scripts/ecs/task-def-validator.json \
  --query 'taskDefinition.taskDefinitionArn' --output text

aws ecs register-task-definition \
  --cli-input-json file://scripts/ecs/task-def-alerter.json \
  --query 'taskDefinition.taskDefinitionArn' --output text
```

### ECS Services

Start one service at a time — verify each hop before the next.

```bash
# ── 1. Producer ───────────────────────────────────────────────────────────────
aws ecs create-service \
  --cluster xlrp \
  --service-name producer \
  --task-definition xlrp-producer \
  --desired-count 1 \
  --launch-type FARGATE \
  --network-configuration \
    "awsvpcConfiguration={subnets=[subnet-0eb084d2f6c2328f9,subnet-04869334cc13c5e0a],securityGroups=[sg-0a7cbd6768b28a3bf],assignPublicIp=ENABLED}"

# Verify: service is RUNNING
aws ecs describe-services --cluster xlrp --services producer \
  --query 'services[0].{Status:status,Running:runningCount,Desired:desiredCount}'

# Verify: messages flowing into xrpl.raw
KAFKA_BOOTSTRAP=<bootstrap-endpoint> python scripts/tail_topic.py xrpl.raw

# ── 2. Validator ──────────────────────────────────────────────────────────────
aws ecs create-service \
  --cluster xlrp \
  --service-name validator \
  --task-definition xlrp-validator \
  --desired-count 1 \
  --launch-type FARGATE \
  --network-configuration \
    "awsvpcConfiguration={subnets=[subnet-0eb084d2f6c2328f9,subnet-04869334cc13c5e0a],securityGroups=[sg-0a7cbd6768b28a3bf],assignPublicIp=ENABLED}"

# Verify: messages flowing into xrpl.payments
KAFKA_BOOTSTRAP=<bootstrap-endpoint> python scripts/tail_topic.py xrpl.payments

# Verify: items in dedup table
aws dynamodb scan --table-name dedup --region eu-north-1 --max-items 3

# ── 3. Alerter ────────────────────────────────────────────────────────────────
aws ecs create-service \
  --cluster xlrp \
  --service-name alerter \
  --task-definition xlrp-alerter \
  --desired-count 1 \
  --launch-type FARGATE \
  --network-configuration \
    "awsvpcConfiguration={subnets=[subnet-0eb084d2f6c2328f9,subnet-04869334cc13c5e0a],securityGroups=[sg-0a7cbd6768b28a3bf],assignPublicIp=ENABLED}"

# Verify: alerts flowing (may need to wait for critical accounts to accumulate)
KAFKA_BOOTSTRAP=<bootstrap-endpoint> python scripts/tail_topic.py xrpl.alerts

# ── Check logs for any service ────────────────────────────────────────────────
aws logs tail /xlrp/producer  --follow
aws logs tail /xlrp/validator --follow
aws logs tail /xlrp/alerter   --follow
```

---

## Phase 2g — EMR Serverless (Speed Layer)

### Grant IAM user EMR permissions

```bash
aws iam put-user-policy --user-name xrpl-app --policy-name EMRServerlessAccess \
  --policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"emr-serverless:*","Resource":"*"}]}'
```

### Package and upload Spark job

```bash
make package-spark
aws s3 cp dist/job.py s3://xlrp-051820856396-eu-north-1/jobs/job.py
aws s3 cp dist/dependencies.zip s3://xlrp-051820856396-eu-north-1/jobs/dependencies.zip
aws s3 cp dist/pyspark_venv.tar.gz s3://xlrp-051820856396-eu-north-1/jobs/pyspark_venv.tar.gz
```

### Create EMR Serverless application

```bash
aws emr-serverless create-application \
  --name xlrp-speed-layer \
  --type SPARK \
  --release-label emr-7.3.0 \
  --region eu-north-1 \
  --query 'applicationId' --output text

# Start the application
aws emr-serverless start-application --application-id <app-id> --region eu-north-1

# Wait until STARTED
aws emr-serverless get-application --application-id <app-id> \
  --region eu-north-1 --query 'application.state' --output text
```

### Submit the Spark streaming job

```bash
bash scripts/ecs/submit-spark-job.sh
# → prints jobRunId

# Check job status
aws emr-serverless get-job-run --application-id <app-id> --job-run-id <job-run-id> \
  --region eu-north-1 --query 'jobRun.state' --output text

# Verify: features appearing in DynamoDB
aws dynamodb scan --table-name features --region eu-north-1 --max-items 3
```

---

## Phase 2h — Teardown

Run at the end of every session to stop paying. Order matters — delete dependents before their dependencies.

```bash
# 0. Stop EMR job and application
aws emr-serverless cancel-job-run --application-id <app-id> --job-run-id <job-run-id> --region eu-north-1
aws emr-serverless stop-application --application-id <app-id> --region eu-north-1
aws emr-serverless delete-application --application-id <app-id> --region eu-north-1

# 1. Scale ECS services to 0
aws ecs update-service --cluster xlrp --service producer  --desired-count 0
aws ecs update-service --cluster xlrp --service validator --desired-count 0
aws ecs update-service --cluster xlrp --service alerter   --desired-count 0

# 2. Delete ECS services and cluster
aws ecs delete-service --cluster xlrp --service producer  --force
aws ecs delete-service --cluster xlrp --service validator --force
aws ecs delete-service --cluster xlrp --service alerter   --force
aws ecs delete-cluster --cluster xlrp

# 3. Delete MSK cluster
aws kafka delete-cluster --cluster-arn <cluster-arn>

# 4. Delete VPC resources (order matters)
aws ec2 delete-security-group --group-id sg-0a7cbd6768b28a3bf
aws ec2 delete-security-group --group-id sg-0bb2804f0f17ca049
aws ec2 delete-security-group --group-id sg-08473d95d69c0cc86
aws ec2 delete-subnet --subnet-id subnet-0eb084d2f6c2328f9
aws ec2 delete-subnet --subnet-id subnet-04869334cc13c5e0a
aws ec2 detach-internet-gateway --internet-gateway-id igw-0a65f6030421b6e37 --vpc-id vpc-084f63e6bd29ef253
aws ec2 delete-internet-gateway --internet-gateway-id igw-0a65f6030421b6e37
aws ec2 delete-route-table --route-table-id rtb-0b09f0aba12405a59
aws ec2 delete-vpc --vpc-id vpc-084f63e6bd29ef253

# 5. Check cost next day
# Cost Explorer → filter tag project=xlrp → group by service
```

---

## Resource IDs (this session)

| Resource | ID |
|---|---|
| Account | `051820856396` |
| S3 bucket | `xlrp-051820856396-eu-north-1` |
| ECR repo | `051820856396.dkr.ecr.eu-north-1.amazonaws.com/xlrp-services` |
| VPC | `vpc-084f63e6bd29ef253` |
| Subnet 1 (eu-north-1a) | `subnet-0eb084d2f6c2328f9` |
| Subnet 2 (eu-north-1b) | `subnet-04869334cc13c5e0a` |
| Internet Gateway | `igw-0a65f6030421b6e37` |
| Route Table | `rtb-0b09f0aba12405a59` |
| SG xlrp-services | `sg-0a7cbd6768b28a3bf` |
| SG xlrp-emr | `sg-0bb2804f0f17ca049` |
| SG xlrp-msk | `sg-08473d95d69c0cc86` |
| MSK cluster | `arn:aws:kafka:eu-north-1:051820856396:cluster/xlrp-msk/dc00d589-9f5a-4d82-9ec9-2e094434fc6a-3` |
| ECS cluster | `arn:aws:ecs:eu-north-1:051820856396:cluster/xlrp` |
| IAM ecs-execution | `arn:aws:iam::051820856396:role/xlrp-ecs-execution` |
| IAM ecs-task | `arn:aws:iam::051820856396:role/xlrp-ecs-task` |
| IAM emr-job | `arn:aws:iam::051820856396:role/xlrp-emr-job` |
| EMR app | `00gatapkkph5sn1d` |
