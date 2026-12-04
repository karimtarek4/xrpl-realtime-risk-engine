# AWS Deployment Plan

> Plan for deploying the XRPL real-time risk engine to AWS.
> Written for Claude Code working in this repo. Follow `CLAUDE.md` while executing it:
> teach before implementing, wait for go-ahead before writing code, never `git commit` / `push` / `pull`
> unless told to, and never update Notion without explicit approval.
> Items marked **(verify)** are assumptions that must be checked against AWS docs or the console before relying on them.

## 1. Goal and scope

Run the pipeline that exists today on AWS, end to end:

```
XRPL ─► producer ─► xrpl.raw ─► validator ─► xrpl.payments / xrpl.dlq
                                   └─► DynamoDB dedup
xrpl.payments ─► speed layer (Spark) ─► DynamoDB features
DynamoDB features ─► alerter ─► xrpl.alerts
```

**In scope:** producer, MSK, validator, speed layer, DynamoDB (`features`, `dedup`), alerter, and the code, config, packaging, IaC and CD needed for them.

**Out of scope here** (later phases in the TODO): archiver and S3 raw zone, batch layer, backfill, decision service, PostgreSQL / FastAPI / Metabase, Airflow, Prometheus / Grafana, Schema Registry, multi-Region.

## 2. Run mode: demo sessions

AWS runs only for a few hours at a time (demo, load test, interview), then the session resources are destroyed. Only cheap **base** resources stay between sessions. This matches `docs/architecture.md` §7 and keeps the bill small.

| Kept between sessions (base) | Created and destroyed per session |
|---|---|
| S3 bucket, ECR repository, DynamoDB tables, IAM roles, budget alert | VPC, MSK cluster, ECS cluster + services, EMR Serverless application + job |

Consequence to remember: **every session has a brand-new Kafka cluster**, so Spark must use a **new checkpoint folder per session** (old checkpoints hold offsets that don't exist on the new cluster — see Problems Faced #1 in Notion).

## 3. Target architecture and decisions

| Piece | AWS service | Why (and the alternative) |
|---|---|---|
| Kafka | **MSK provisioned**, 2 × `kafka.t3.small`, 2 AZs, Kafka version closest to local 3.9 | Real managed Kafka at the lowest MSK price. MSK Serverless: no sizing, IAM-only auth, but ~$0.77/h for our 15 partitions. Kafka on EC2: cheapest, but self-managed and a single point of failure |
| Producer | **ECS Fargate**, exactly **1** task | The XRPL WebSocket stays open; Lambda stops after 15 min. Two producers would ingest every event twice |
| Validator | **ECS Fargate**, 1 task (can scale to 3 = partitions of `xrpl.raw`) | Same image as producer. Dedup is durable in DynamoDB, so restarts and extra instances are safe |
| Alerter | **ECS Fargate**, 1 task | Same image. Scans `features` every 60 s |
| Speed layer | **EMR Serverless**, Spark 3.5 release, **streaming job mode** (`--mode STREAMING`) | No cluster to run; AWS auto-retries the job and moves it to a healthy AZ. Alternative: EMR on EC2 (see YARN / cluster mode yourself, but a cluster bills even when idle) |
| Serving | **DynamoDB** `features` (`account_id` + `feature_set`, TTL `expires_at`) and `dedup` (`event_id`, TTL `expires_at`) | Already created in `eu-north-1` by `scripts/setup_dynamodb.py`. On-demand billing |
| Files | **S3** bucket + **ECR** repository | Spark job code, checkpoints, EMR logs; container image |
| Region | `eu-north-1` | DynamoDB tables already live there. **(verify)** MSK and EMR Serverless are available there |

Network choices:

- One VPC, **2 public subnets in 2 AZs** (MSK needs brokers in at least 2 AZs).
- **No NAT Gateway** (it bills every hour, even idle). Fargate tasks get a **public IP** to reach XRPL and ECR; S3 and DynamoDB are reached through free **gateway VPC endpoints**.
- EMR Serverless runs inside the VPC subnets with **no internet access**, so it must not download anything at start (no `--packages`; jars and Python deps come from S3 or a custom image).
- Security groups: `sg-msk` accepts Kafka traffic only from `sg-services` (Fargate) and `sg-emr`.

Kafka client auth: **plaintext inside the VPC** first (security groups are the fence), chosen by config. Move to **IAM auth** later (needs `aws-msk-iam-sasl-signer-python` for aiokafka and the `aws-msk-iam-auth` jar for Spark — **(verify)**).

Topics (create from code, not the `kafka-init` container):

| Topic | Partitions | Replication factor | Retention |
|---|---|---|---|
| `xrpl.raw`, `xrpl.payments`, `xrpl.dlq`, `xrpl.decisions`, `xrpl.alerts` | 3 | 2 (only 2 brokers; production would use 3 brokers / RF 3) | 48 h |

## 4. Cost

Rough, from AWS list prices for us-east-1 (Stockholm differs a little). Check the real cost in Cost Explorer after each session.

| Piece | ≈ per hour |
|---|---|
| MSK provisioned, 2 × `kafka.t3.small` | ≈ $0.09 **(verify on the MSK pricing page for eu-north-1)** |
| EMR Serverless, 4 vCPU + 12 GB (driver + 1 executor) | ≈ $0.28 ($0.052624 / vCPU-hour, $0.0057785 / GB-hour) |
| Fargate, 3 tasks × 0.25 vCPU + 0.5 GB | ≈ $0.04 ($0.000011244 / vCPU-second, $0.000001235 / GB-second) |
| DynamoDB on-demand, S3, CloudWatch logs, public IPv4 | a few cents |
| **Total** | **≈ $0.45 / h → about $2 for a 4-hour session** |

For comparison, MSK Serverless alone: $0.75 / cluster-hour + $0.0015 / partition-hour ≈ $0.77 / h.
Idle cost between sessions: storage only (S3, ECR, DynamoDB items) — cents per month.

## 5. Phase 2: deploy by hand, one hop at a time

Do each step manually once (console + AWS CLI) before automating it in phase 3. Check each hop before moving on.

### 2a. Account guardrails

- [ ] Work as an IAM / Identity Center user, not root; MFA on root.
- [ ] AWS Budgets email alert (e.g. $20 / month).
- [ ] Confirm `eu-north-1` offers MSK and EMR Serverless **(verify)**.
- [ ] Tag every resource `project=xlrp` (Cost Explorer then shows the project's cost).

### 2b. Prepare the code (config and packaging only, no logic changes)

Do these one at a time, each with: explanation → manual try → go-ahead → code → tests green (`make test`, `ruff check .`).

1. **`config.py` with env vars and an `APP_ENV` guard.**
   - New module (e.g. `common/config.py`) read by producer, validator, alerter and the Spark job.
   - Settings: `APP_ENV` (`dev` | `prod`), `KAFKA_BOOTSTRAP`, `KAFKA_SECURITY_PROTOCOL` (`PLAINTEXT` now, IAM later), `AWS_REGION`, `FEATURES_TABLE`, `DEDUP_TABLE`, topic names, `CHECKPOINT_PATH`, `STARTING_OFFSETS`, `FAIL_ON_DATA_LOSS`, `ALERT_RISK_LEVEL`.
   - In `dev`, today's values are defaults. In `prod`, a missing setting raises at startup with a clear message (a forgotten var must not silently fall back to `localhost:9092`).
   - Replace the hardcoded values: `job.py` (`KAFKA_BOOTSTRAP = "kafka:29092"`, `CHECKPOINT_PATH_DYNAMO`, `startingOffsets`), `consumers/validator/consumer.py`, `risk_engine/alerter.py`, `producers/xrpl_producer/sinks.py` (`localhost:9092` defaults).
   - `startingOffsets` only applies on the first start with an empty checkpoint; keep `earliest` as default (a fresh session cluster should be read from the start).
2. **Remove `.master("spark://spark-master:7077")` from `job.py`.** Settings in code beat `spark-submit` flags, so it would break on EMR. `submit.sh` passes `--master` locally.
3. **Stop passing access keys to `boto3`** in `job.py`, `consumer.py`, `alerter.py`, `scripts/setup_dynamodb.py`. Let boto3 use its default credential chain (`.env` env vars locally, the ECS task role / EMR job role on AWS). Keep `load_dotenv()` dev-only.
4. **Producer entrypoint:** a real module, e.g. `producers/xrpl_producer/__main__.py` (`python -m producers.xrpl_producer`), reading config; the `experiments/` script stays for dev. Update `make producer`.
5. **One Dockerfile for the Python services** (`docker/Dockerfile.services`): slim Python 3.11, `requirements.txt`, the repo packages; command chosen per service (`python -m producers.xrpl_producer`, `python -m consumers.validator.consumer`, `python -m risk_engine.alerter`). Logs to stdout. No `.env` in the image (add a `.dockerignore`).
6. **Topic script** `scripts/create_topics.py`: idempotent, uses aiokafka's admin client, creates the topics in §3 (partitions, RF, retention from config). Runnable locally and as a one-off ECS task. Keep `kafka-init` for local compose or replace it with this script.
7. **Topic tail script** `scripts/tail_topic.py`: prints N messages from a topic; used to check each hop from inside the VPC (one-off ECS task) since your laptop can't reach MSK.
8. **Package the Spark job for EMR Serverless:**
   - Zip `risk_engine/` (+ `config.py`) → `--py-files`; `thresholds.yml` must be found next to the scorer inside the zip, or passed as a file **(verify the load path in `risk_engine/scorer.py` works from a zip; if not, read it via `pkgutil`/`importlib.resources` or ship it with `--files`)**.
   - Remove the `sys.path.insert(0, "/opt/spark")` dependency (use `--py-files` locally too).
   - Kafka connector without internet: upload `spark-sql-kafka-0-10_2.12-3.5.x`, `spark-token-provider-kafka-0-10`, `kafka-clients`, `commons-pool2` jars to `s3://<bucket>/jobs/jars/` and pass `--jars`. **(verify)** whether the EMR release already bundles the Kafka connector (see "Supported streaming connectors" in the EMR Serverless guide).
   - Python deps (`boto3`, `pyyaml`): **(verify)** which are on the EMR image; if missing, use a **custom EMR Serverless image** (`FROM public.ecr.aws/emr-serverless/spark/emr-7.x`, `pip install pyyaml boto3`) pushed to ECR.
   - `scripts/package_spark_job.sh` builds the zip and uploads it with the jars to S3.
9. **`failOnDataLoss=true` outside dev** (from config). Losing data should stop the job, not be skipped silently.
10. **Docs:** fill `docs/deployment.md` as steps are done (short: what runs where, how to start/stop a session). Keep READMEs short (see `CLAUDE.md`).

### 2c. Base resources (once, kept between sessions)

- [ ] S3 bucket `xlrp-<account-id>-eu-north-1` with prefixes `jobs/`, `checkpoints/`, `logs/`; block public access; lifecycle rule deleting `checkpoints/` and `logs/` after e.g. 14 days.
- [ ] ECR repository `xlrp-services` (+ `xlrp-spark` if a custom EMR image is needed).
- [ ] DynamoDB: tables exist with TTL. Turn on **PITR** on `features`.
- [ ] IAM roles (least privilege, scoped to the exact table / bucket ARNs):

| Role | Trusted by | Allowed to |
|---|---|---|
| `xlrp-producer-task` | ECS tasks | nothing besides what the execution role covers |
| `xlrp-validator-task` | ECS tasks | `dynamodb:GetItem`, `dynamodb:PutItem` on `dedup` |
| `xlrp-alerter-task` | ECS tasks | `dynamodb:Scan`, `dynamodb:UpdateItem` on `features` |
| `xlrp-ecs-execution` | ECS tasks | pull from ECR, write CloudWatch Logs |
| `xlrp-emr-job` | EMR Serverless | `s3:GetObject` on `jobs/*`; read/write `checkpoints/*`, `logs/*`; `s3:ListBucket`; `dynamodb:PutItem`, `dynamodb:BatchWriteItem` on `features` |

### 2d. Network (per session)

- [ ] VPC, 2 public subnets in 2 AZs, internet gateway, route table.
- [ ] Gateway endpoints for S3 and DynamoDB attached to the route table.
- [ ] Security groups `sg-services`, `sg-emr`, `sg-msk` (MSK inbound 9092 from the other two only).

### 2e. MSK (per session; start it first, creation takes a while — note how long)

- [ ] MSK provisioned: 2 × `kafka.t3.small`, the 2 subnets, `sg-msk`, small EBS volume per broker, plaintext client traffic allowed inside the VPC.
- [ ] Get the bootstrap string: `aws kafka get-bootstrap-brokers --cluster-arn <arn>`.
- [ ] Run `scripts/create_topics.py` as a one-off Fargate task.

### 2f. Deploy one hop at a time (per session)

ECS cluster (Fargate), one task definition per service from the same image, env vars from config (`APP_ENV=prod`), the default `awslogs` log driver (plain stdout, enough to debug the first deploy), public IP on, `sg-services`.

1. [ ] **Producer** service (desired count 1) → `scripts/tail_topic.py xrpl.raw` shows envelopes.
2. [ ] **Validator** service (desired 1) → messages in `xrpl.payments` and `xrpl.dlq`; new items in DynamoDB `dedup`.
3. [ ] **Speed layer** on EMR Serverless:
   - Create the application (Spark, release with Spark 3.5, small max capacity, network config = the 2 subnets + `sg-emr`).
   - `aws emr-serverless start-job-run --mode STREAMING` with `entryPoint s3://<bucket>/jobs/job.py`, `--py-files`, `--jars`, env/conf for config, `CHECKPOINT_PATH=s3://<bucket>/checkpoints/<session-date>/features_dynamo`, logs to `s3://<bucket>/logs/`.
   - Size small: driver 2 vCPU / 4 GB, 1 executor 2 vCPU / 8 GB.
   - Check: rows in `features` about every minute; job logs in S3 / the EMR Studio UI.
4. [ ] **Alerter** service (desired 1) → messages in `xrpl.alerts` (temporarily set `ALERT_RISK_LEVEL=high` to force some).

### 2g. Tear down (end of every session)

- [ ] Cancel the EMR job run, stop / delete the EMR application.
- [ ] Scale ECS services to 0, delete the ECS cluster.
- [ ] Delete the MSK cluster, then the VPC pieces.
- [ ] Next day: read the session cost in Cost Explorer (filter `project=xlrp`) and write it down.

### Phase 2 is done when

- [ ] Verified end to end on AWS: XRPL → MSK → validator → MSK → EMR → DynamoDB → alerter.
- [ ] Torn down, only base resources left, and the session cost is known.
- [ ] Problems hit along the way are listed for the Notion "Problems Faced" page (ask before writing to Notion).

## 6. Phase 3: infrastructure as code and CD

Automate only what was done by hand in phase 2.

- [ ] **Terraform** in `infra/`, two root modules:
  - `infra/base`: S3, ECR, DynamoDB (import the existing tables with `terraform import`), IAM roles, budget. Applied once.
  - `infra/session`: VPC, endpoints, security groups, MSK, ECS cluster + task definitions + services, EMR Serverless application. Created and destroyed per session. Reads base outputs via `terraform_remote_state` or data sources.
  - Remote state in the S3 bucket (+ state locking), all resources tagged `project=xlrp`.
- [ ] **Makefile targets:**
  - `make aws-up`: `terraform apply` session → create topics (one-off task) → start ECS services → `scripts/start_speed_layer.sh` (EMR job with a new checkpoint folder per session).
  - `make aws-down`: cancel the EMR job → `terraform destroy` session.
  - `make aws-status`: ECS service status, EMR job state, latest `features` item.
- [ ] **GitHub Actions → AWS with OIDC** (an IAM role GitHub assumes; no stored keys).
- [ ] **CD on merge to `main`:** build and push `xlrp-services` to ECR (tag = git SHA); package and upload the Spark job zip to `s3://<bucket>/jobs/<sha>/`. Deploying a new version = next `make aws-up` picks the latest tag.
- [ ] Keep CI as is (`ruff` + `pytest`, unit tests only); add a Docker build step for `Dockerfile.services`.
- [ ] One place for dev vs prod config (env files or Terraform variables): Kafka endpoint, auth mode, S3 paths, `startingOffsets`, `APP_ENV`.
- [ ] Update `docs/architecture.md` §7 and the diagram (they still say "Spark on EMR, other services on EC2"), and `README.md` if anything changes.

## 7. Logging (after phases 2 and 3 are done)

> Start this only once the original plan is finished: deployed end to end by hand (phase 2) and automated (phase 3). Until then, services keep their current output, which Fargate (`awslogs`) and EMR (S3 logs) already capture.

**Goal:** when something breaks during a session, find what and where in minutes. Fargate and EMR Serverless have no machine to log in to, so logs are the only window.

**Today:** the producer, validator and alerter use Python's `logging`, but only the alerter configures it (`basicConfig`); `job.py` uses `print`. Output is plain text.

### Rules

- **Log to stdout only.** The platform ships it (ECS `awslogs` driver, EMR monitoring config). No log files inside containers: they disappear when the task stops.
- **One shared setup**, e.g. `common/logging.py` with `setup_logging(service)`, called once at startup by every service (replaces `print` in `job.py` and the `basicConfig` in the alerter).
- **Format from config:** `LOG_FORMAT=text` in dev (readable), `json` in prod (CloudWatch Logs Insights can filter and count by field). Level from `LOG_LEVEL` (default `INFO`).
- **Fields on every line:** `ts` (UTC ISO), `level`, `service`, `logger`, `msg`, plus context when known: `event_id`, `account_id`, `topic`, `partition`, `offset`, `batch_id`. Use `extra=` / a small helper, not string formatting, so fields stay searchable.
- **Summaries, not one line per event.** XRPL sends many transactions per second; one `INFO` line per event would be millions of lines a day (= cost and noise). Log a **per-minute summary** at `INFO`; per-event lines only at `DEBUG` or for errors.
- **Never log secrets** (no env dumps, no credentials) and no full payloads at `INFO`.
- **Errors carry context and the stack trace** (`log.exception(...)` with `event_id`, partition, offset), so one line tells you which record failed.

### What each service logs

| Service | Startup (`INFO`) | Every minute (`INFO`) | `WARNING` / `ERROR` |
|---|---|---|---|
| Producer | XRPL URL, topic, Kafka bootstrap (no secrets) | messages sent, last `ledger_index` | disconnect + reconnect with backoff seconds; envelope errors with tx hash; Kafka send failures |
| Validator | topics, group id, tables | consumed, → `xrpl.payments`, → `xrpl.dlq` by `reason_code`, duplicates skipped | DynamoDB / Kafka errors with `event_id`, partition, offset; commit failures |
| Speed layer | Kafka topic, checkpoint path, window settings | per micro-batch: `batch_id`, rows written, highest risk level, duration (from the query's `lastProgress`: input rows/s, processed rows/s) | DynamoDB write failures with `batch_id`; Spark's own logs stay at `WARN` |
| Alerter | table, risk level, scan interval | items found, alerts sent, cycle duration | publish or `UpdateItem` failures with `account_id` |

Example prod line:

```json
{"ts": "2026-12-10T14:03:00Z", "level": "INFO", "service": "validator", "logger": "consumers.validator.consumer", "msg": "minute summary", "consumed": 2410, "payments": 214, "dlq": 2196, "duplicates": 0}
```

### Where logs go on AWS

| Service | Destination | Notes |
|---|---|---|
| Producer, validator, alerter (Fargate) | CloudWatch Logs `/xlrp/<service>` via the `awslogs` driver | one stream per task |
| Speed layer (EMR Serverless) | `s3://<bucket>/logs/emr/` and CloudWatch Logs `/xlrp/speed-layer` | streaming jobs rotate logs automatically; **(verify)** the CloudWatch option and IAM actions |

- **Retention:** 7 days on the log groups, 14 days on `s3://<bucket>/logs/` (lifecycle rule). Without retention, log storage grows forever.
- **Cost:** CloudWatch Logs charges per GB ingested and per GB stored **(verify the price for eu-north-1)**; the per-minute summaries keep volume small. CloudWatch Logs is available on the Free plan.

### How to read them

```bash
aws logs tail /xlrp/validator --follow                # live tail from your laptop
aws logs tail /xlrp/producer --since 1h --filter-pattern ERROR
```

Logs Insights examples:

```
fields ts, service, msg, event_id | filter level = "ERROR" | sort ts desc | limit 50
fields dlq, payments | filter msg = "minute summary" | stats sum(dlq), sum(payments) by bin(5m)
```

### Tests

- Unit test for the JSON formatter: required fields present, valid JSON, extra context fields kept, no secret-looking keys.
- Existing tests keep passing with logging configured (`caplog` where a test checks a log line).

### Steps

- [ ] Shared logging setup (`common/logging.py`), JSON in prod / text in dev, replace `print` in `job.py`.
- [ ] Per-minute summaries and error context in each service (table above), with tests.
- [ ] CloudWatch log groups `/xlrp/<service>` with 7-day retention, added to `infra/base`; point the ECS task definitions and the EMR job at them (EMR job role needs write access to its log group, **(verify)** the exact actions).
- [ ] Metric filter on `ERROR` → CloudWatch alarm → email (SNS).
- [ ] Done when: each service's JSON logs show up in its log group, and a deliberately wrong setting (e.g. a wrong table name) gives one clear `ERROR` line with context.

### Later (phase 4)

- Metrics and dashboards (consumer lag, events/s, end-to-end latency, reconnects) and alerting on "no data for N seconds" (phase 4, see the TODO).

## 8. Known risks and follow-ups (not blockers for phase 2)

- **Producer restarts lose events** (no gap detection yet) → phase 4: gap detection on `ledger_index` + backfill.
- **RF 2 on 2 brokers** is a demo setting → production: 3 brokers, RF 3, `min.insync.replicas=2`.
- **Plaintext Kafka inside the VPC** → move to IAM auth.
- **Alerter `Scan` every 60 s** is fine on a small TTL'd table; at scale use a GSI on `risk_level` or publish alerts from the speed layer.
- **Alerter producer** has no `enable_idempotence` / `acks="all"` (unlike producer and validator); consider aligning.
- **Validator dedup** is check-then-write (not atomic); a conditional `PutItem` (`attribute_not_exists(event_id)`) would close the race when scaling to several tasks.
- Phase 1 TODO item "make `MAX_BATCHES` dev-only" looks outdated: `job.py` no longer has it.

## 9. Sources

- [Amazon MSK pricing](https://aws.amazon.com/msk/pricing/)
- [Amazon EMR pricing (Serverless)](https://aws.amazon.com/emr/pricing/)
- [AWS Fargate pricing](https://aws.amazon.com/fargate/pricing/)
- [EMR Serverless streaming jobs](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/jobs-streaming.html)
- [EMR Serverless supported streaming connectors](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/jobs-spark-streaming-connectors.html)
