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
- [x] DynamoDB `features` → alerter → `xrpl.alerts` (alerter runs cleanly, publishes on threshold hit)
- [x] Session torn down via `make aws-down`, only base resources remain
- [x] Session cost confirmed in Cost Explorer

---

## Phase 3 — Infrastructure as code (in progress)

Automate everything from Phase 2 so a session starts with `make aws-up` and ends with `make aws-down`.

### Done

- [x] **Terraform** in `infra/`:
  - `infra/bootstrap` — S3 state bucket (local state, run once before anything else).
  - `infra/base` — ECR, DynamoDB tables (`features`, `dedup`), all IAM roles. Applied once.
  - `infra/session` — VPC + endpoints + security groups + MSK + ECS cluster/tasks/services + EMR Serverless application. Created and destroyed per session.
  - Remote state in S3 (`xlrp-tfstate-*` bucket), all resources tagged `project=xlrp`.
- [x] **Makefile targets:**
  - `make aws-bootstrap` / `make aws-base` — one-time setup
  - `make aws-up` — provision session infra + write `scripts/session-state.env` + create Kafka topics via one-off ECS task
  - `make aws-down` — cancel EMR jobs + stop EMR app + destroy session infra
  - `make aws-push` — build Docker image for linux/amd64 and push to ECR + stage Kafka JARs to S3
  - `make aws-upload-spark` — package Spark job + upload `job.py` and `dependencies.zip` to S3
  - `make aws-deploy` — `aws-push` + `aws-upload-spark` + `aws-redeploy` (force new ECS deployment)
  - `make aws-submit` — submit Spark streaming job to EMR
  - `make aws-status` — ECS/MSK/EMR health in one table
  - `make aws-logs` — tail latest EMR driver stderr from S3

### Remaining

- [ ] **CI/CD:**
  - GitHub Actions assumes an IAM role via OIDC (no stored keys)
  - On merge to `main`: build and push `xlrp-services` to ECR (tag = git SHA), package and upload Spark job to S3
  - Flip ECR back to `IMMUTABLE` once `:latest` is no longer used
  - Next `make aws-up` picks up the new tag automatically
- [ ] **Custom Docker image for EMR** — `FROM public.ecr.aws/emr-serverless/spark/emr-7.x`, pre-install `pyyaml aiokafka`, push to ECR. Eliminates the `dependencies.zip` rebuild on every package change.
- [ ] **`xlrp-init` task definition** — generalize `create-topics-task` into a reusable admin runner with a scoped IAM role (topic ops, dedup wipes, feature backfills).

---

## Teardown reference (manual fallback)

`make aws-down` handles this automatically. Manual steps below in case Terraform state is lost.

```bash
# EMR
APP_ID=$(grep EMR_APPLICATION_ID scripts/session-state.env | cut -d= -f2)
aws emr-serverless list-job-runs --application-id $APP_ID --region eu-north-1 \
  --states RUNNING PENDING SCHEDULED --query 'jobRuns[*].jobRunId' --output text | \
  xargs -I {} aws emr-serverless cancel-job-run --application-id $APP_ID --job-run-id {} --region eu-north-1
aws emr-serverless stop-application --application-id $APP_ID --region eu-north-1

# ECS (scale to 0 first, then delete)
for svc in xlrp-producer xlrp-validator xlrp-alerter; do
  aws ecs update-service --cluster xlrp --service $svc --desired-count 0 --region eu-north-1
done

# MSK
aws kafka delete-cluster --cluster-arn <cluster-arn> --region eu-north-1
```

Delete stopped EMR applications promptly — they count against the account's concurrent vCPU quota.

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
