# AWS Deployment Plan

XRPL real-time risk engine on AWS, deployed and verified end to end.

---

## Pipeline

```
XRPL ──► producer ──► xrpl.raw ──► validator ──► xrpl.payments / xrpl.dlq
                                        └──► DynamoDB dedup
xrpl.payments ──► speed layer (Spark) ──► DynamoDB features
DynamoDB features ──► alerter ──► xrpl.alerts
```

---

## Run mode — demo sessions

AWS runs for a few hours at a time, then session resources are torn down. Only cheap base resources stay between sessions.

| Kept between sessions | Created per session |
|---|---|
| S3, ECR, DynamoDB, IAM roles, budget alert | VPC, MSK, ECS cluster + services, EMR application + job |

Every session gets a fresh Kafka cluster. Spark must use a **new checkpoint path per session** — old checkpoints hold offsets that don't exist on the new cluster.

---

## Architecture decisions

| Component | Service | Reason |
|---|---|---|
| Kafka | MSK provisioned, 2 × `kafka.t3.small`, Kafka 3.9.x | Managed Kafka at lowest MSK price |
| Producer | ECS Fargate, 1 task | XRPL WebSocket must stay open; Lambda stops at 15 min |
| Validator | ECS Fargate, 1 task | Dedup is durable in DynamoDB, so restarts are safe |
| Alerter | ECS Fargate, 1 task | Same image as validator |
| Speed layer | EMR Serverless, Spark 3.5 | No cluster to manage; AWS auto-retries the job |
| Serving | DynamoDB `features` + `dedup` | On-demand billing, TTL auto-cleanup |
| Artifacts | S3 + ECR | Spark job code, checkpoints, EMR logs, container image |
| Region | `eu-north-1` | DynamoDB tables already live there |

**Network:** one VPC, 2 public subnets in 2 AZs, no NAT Gateway (saves ~$30/mo). Fargate tasks get a public IP to reach XRPL and ECR. S3 and DynamoDB use free gateway VPC endpoints. EMR runs inside the VPC — it must not download anything at job start (no `--packages`; JARs come from S3).

**Kafka auth:** plaintext inside the VPC for now. Security groups are the fence.

**Topics:** `xrpl.raw`, `xrpl.payments`, `xrpl.dlq`, `xrpl.decisions`, `xrpl.alerts` — 3 partitions, RF 2, 48h retention.

---

## Cost per session (~4 hours)

| Resource | ≈ per hour |
|---|---|
| MSK, 2 × `kafka.t3.small` | $0.09 |
| EMR Serverless, 4 vCPU + 12 GB | $0.28 |
| Fargate, 3 tasks × 0.25 vCPU + 0.5 GB | $0.04 |
| DynamoDB, S3, CloudWatch, public IPv4 | ~$0.05 |
| **Total** | **≈ $0.46 / h → ~$2 for a 4-hour session** |

Idle cost between sessions: cents per month (S3 + ECR storage only).

---

## Phase 2 — Manual deployment (complete)

### Base resources (once, permanent)

- [x] S3 bucket `xlrp-051820856396-eu-north-1` — prefixes `jobs/`, `checkpoints/`, `logs/`
- [x] ECR repository `xlrp-services`
- [x] DynamoDB tables `features` and `dedup` with TTL enabled
- [x] IAM roles:

| Role | Used by | Permissions |
|---|---|---|
| `xlrp-ecs-execution` | ECS agent | Pull ECR image, write CloudWatch Logs + `logs:CreateLogGroup` on `/xlrp/*` |
| `xlrp-producer-task` | Producer container | None (producer only writes to Kafka) |
| `xlrp-validator-task` | Validator container | `dynamodb:GetItem`, `dynamodb:PutItem` on `dedup` |
| `xlrp-alerter-task` | Alerter container | `dynamodb:Scan`, `dynamodb:UpdateItem` on `features` |
| `xlrp-emr-job` | EMR Serverless | S3 read/write on `jobs/`, `checkpoints/`, `logs/`; DynamoDB write on `features` |

### Per-session setup

**Network**
- [x] VPC `10.0.0.0/16`, 2 public subnets (`eu-north-1a`, `eu-north-1b`), internet gateway, route table
- [x] Gateway VPC endpoints for S3 and DynamoDB
- [x] Security groups: `xlrp-services` (Fargate), `xlrp-emr` (EMR), `sg-msk` (MSK inbound port 9092 from the other two only)

**MSK**
- [x] 2 × `kafka.t3.small`, Kafka 3.9.x, 2 subnets, `sg-msk`, plaintext
- [x] Bootstrap string retrieved via `aws kafka get-bootstrap-brokers`
- [x] Topics created via one-off ECS task (MSK has no public IPs; run from inside the VPC). See `scripts/ecs/create-topics-task.sh`.

**ECS**
- [x] Producer service — running, feeding `xrpl.raw`
- [x] Validator service — running, routing to `xrpl.payments` and `xrpl.dlq`, writing dedup to DynamoDB
- [x] Alerter service — running

> Apple Silicon: always build with `--platform linux/amd64`. Fargate is x86. See `scripts/ecs/build-and-push.sh`.

**EMR Serverless**
- [x] Application `00gatcsc0tg4q21d` — Spark 3.5 (emr-7.3.0), `eu-north-1`, **created with `--network-configuration`** (VPC subnets + `xlrp-emr` SG — required for MSK access)
- [x] Job running, writing to DynamoDB `features` (2300+ rows confirmed)
- [x] Env vars passed via `spark.emr-serverless.driverEnv.*`: `APP_ENV`, `KAFKA_BOOTSTRAP`, `CHECKPOINT_PATH`, `FEATURES_TABLE`, `AWS_REGION`
- [x] Kafka JARs pre-staged at `s3://xlrp-051820856396-eu-north-1/jars/` (no Maven access on EMR — always use `--jars`)
- [x] Python deps in `dependencies.zip` via `--py-files`. Do not use `spark.archives` — timing issue with driver Python selection.

Submit: `bash scripts/ecs/submit-spark-job.sh`

### End-to-end verified

- [x] XRPL → MSK → validator → MSK → EMR → DynamoDB `features` ✓
- [ ] DynamoDB `features` → alerter → `xrpl.alerts` (run with `ALERT_RISK_LEVEL=high` to force alerts)
- [ ] Session torn down, only base resources remain
- [ ] Session cost read in Cost Explorer

---

## Teardown (every session)

```bash
# EMR
aws emr-serverless cancel-job-run --application-id 00gatcsc0tg4q21d --job-run-id <job-run-id> --region eu-north-1
aws emr-serverless stop-application --application-id 00gatcsc0tg4q21d --region eu-north-1
aws emr-serverless delete-application --application-id 00gatcsc0tg4q21d --region eu-north-1

# ECS (scale to 0 first, then delete cluster)
aws ecs update-service --cluster xlrp --service xlrp-producer --desired-count 0 --region eu-north-1
aws ecs update-service --cluster xlrp --service xlrp-validator --desired-count 0 --region eu-north-1
aws ecs update-service --cluster xlrp --service xlrp-alerter --desired-count 0 --region eu-north-1
aws ecs delete-cluster --cluster xlrp --region eu-north-1

# MSK (wait for DELETING before removing the VPC)
aws kafka delete-cluster --cluster-arn <cluster-arn> --region eu-north-1
```

Delete stopped EMR applications promptly — they count against the account's concurrent vCPU quota.

---

## Phase 3 — Infrastructure as code (next)

Automate everything from Phase 2 so a session starts with `make aws-up` and ends with `make aws-down`.

- [ ] **Terraform** in `infra/`:
  - `infra/base` — S3, ECR, DynamoDB, IAM. Applied once. Import existing tables with `terraform import`.
  - `infra/session` — VPC, endpoints, SGs, MSK, ECS, EMR. Created and destroyed per session.
  - Remote state in S3, state locking, all resources tagged `project=xlrp`.
- [ ] **Makefile targets:**
  - `make aws-up` — apply session infra → create topics → start ECS services → submit Spark job
  - `make aws-down` — cancel EMR job → destroy session infra
  - `make aws-status` — ECS service states, EMR job state, latest `features` item
- [ ] **CI/CD:**
  - GitHub Actions assumes an IAM role via OIDC (no stored keys)
  - On merge to `main`: build and push `xlrp-services` to ECR (tag = git SHA), package and upload Spark job to S3
  - Next `make aws-up` picks up the new tag automatically
- [ ] **Custom Docker image for EMR** — `FROM public.ecr.aws/emr-serverless/spark/emr-7.x`, pre-install `pyyaml aiokafka`, push to ECR. Eliminates the zip rebuild on every package change.
- [ ] **`xlrp-init` task definition** for topic creation and other admin ops, scoped IAM role.

---

## Logging (after Phase 3)

Once the pipeline runs reliably, add structured logging.

**Rules:** stdout only, JSON in prod / text in dev, one shared setup (`common/logging.py`), per-minute summaries not per-event lines (XRPL sends thousands of tx/s — per-event INFO would be millions of lines per day).

| Service | Startup | Per-minute summary | On error |
|---|---|---|---|
| Producer | URL, topic, bootstrap | msgs sent, last ledger_index | disconnect, Kafka failures |
| Validator | topics, group, tables | consumed, → payments, → dlq by reason, duplicates | DynamoDB/Kafka errors with event_id + offset |
| Speed layer | topic, checkpoint, window | batch_id, rows written, latency | DynamoDB write failures with batch_id |
| Alerter | table, risk level, interval | items found, alerts sent, cycle time | publish failures with account_id |

Logs go to CloudWatch `/xlrp/<service>` via `awslogs` (Fargate) and to S3 `logs/emr/` (EMR). 7-day retention on log groups, 14-day on S3. Add a CloudWatch alarm on `ERROR` → SNS email.

---

## Known risks

| Risk | Mitigation |
|---|---|
| Producer restart loses events | Phase 4: gap detection on `ledger_index` + backfill |
| RF 2 on 2 brokers | Demo only — production needs 3 brokers, RF 3, `min.insync.replicas=2` |
| Plaintext Kafka inside VPC | Move to IAM auth (needs `aws-msk-iam-sasl-signer-python` for aiokafka + `aws-msk-iam-auth` jar for Spark) |
| Alerter `Scan` every 60s | Fine on a small table; at scale use a GSI on `risk_level` |
| Validator dedup is not atomic | Conditional `PutItem` (`attribute_not_exists(event_id)`) closes the race when scaling to multiple tasks |

---

## Sources

- [MSK pricing](https://aws.amazon.com/msk/pricing/)
- [EMR Serverless pricing](https://aws.amazon.com/emr/pricing/)
- [Fargate pricing](https://aws.amazon.com/fargate/pricing/)
- [EMR Serverless streaming jobs](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/jobs-streaming.html)
