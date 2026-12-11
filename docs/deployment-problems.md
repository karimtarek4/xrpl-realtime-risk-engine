# Deployment Problems & Fixes

Real AWS configuration and permission gaps hit during the first manual deployment.
Each entry is a problem that blocked progress, the fix that worked, and the lesson.

---

## 1. MSK — Kafka 3.6.0 not supported on `kafka.t3.small`

`create-cluster` failed immediately. `kafka.t3.small` only supports certain Kafka versions — 3.6.0 isn't one of them.

**Fix:** Use Kafka `3.9.x`.

**Lesson:** Check the MSK supported versions matrix before picking a broker type + version combination.

---

## 2. Security Group — `sg-` prefix is reserved

AWS rejected the name `sg-services`. The `sg-` prefix is reserved for security group IDs, not names.

**Fix:** Renamed to `xlrp-services`.

---

## 3. CloudWatch — `AccessDeniedException` on `logs:CreateLogGroup`

ECS launched the producer task and immediately died:

```
AccessDeniedException: not authorized to perform: logs:CreateLogGroup
on resource: .../log-group:/xlrp/producer
```

The task definition uses `awslogs-create-group: true` to auto-create log groups. That requires `logs:CreateLogGroup`, which `AmazonECSTaskExecutionRolePolicy` does **not** include — it only grants `CreateLogStream` and `PutLogEvents`.

**Fix:** Inline policy on `xlrp-ecs-execution` granting `logs:CreateLogGroup` on `arn:aws:logs:eu-north-1:<account>:log-group:/xlrp/*`. See `scripts/iam/cloudwatch-policy.json`.

**Lesson:** The managed execution policy is not enough if you use `awslogs-create-group`. Either pre-create log groups or add the missing action.

---

## 4. Config — `CHECKPOINT_PATH` blocked all services at startup

After the CloudWatch fix, the producer still crashed:

```
RuntimeError: [config] CHECKPOINT_PATH must be set when APP_ENV=prod.
```

`common/config.py` is imported by every service. `CHECKPOINT_PATH` was wrapped in `_require()`, so any service importing `common.config` in prod raised at module load — including the producer, which never uses `CHECKPOINT_PATH`.

**Fix:** Changed `CHECKPOINT_PATH` to plain `os.getenv()`. The Spark job validates it internally.

**Lesson:** `_require()` is for vars every service needs. Service-specific required vars belong inside that service, not in shared config.

---

## 5. ECS Fargate — ARM image on an x86 platform

```
CannotPullContainerError: image Manifest does not contain descriptor
matching platform 'linux/amd64'
```

Image built on Apple Silicon (ARM). Fargate runs `linux/amd64`.

**Fix:**
```bash
docker build --platform linux/amd64 -f docker/Dockerfile.python -t xrpl-engine:latest .
```

**Lesson:** Always pass `--platform linux/amd64` when building for Fargate from an M-series Mac. It's baked into `scripts/ecs/build-and-push.sh`.

---

## 6. MSK — Not reachable from a local machine

```
KafkaTimeoutError: Unable to bootstrap from b-1.xlrpmsk...amazonaws.com:9092
```

MSK brokers have no public IP addresses. Adding a local IP to the security group doesn't help — the firewall rule allows traffic, but there's no route from the internet to the brokers.

**Fix:** Run `create_topics.py` as a one-off ECS task inside the VPC. The task inherits VPC routing and can reach MSK. See `scripts/ecs/create-topics-task.sh`.

**Lesson:** MSK admin operations (topic creation, consumer group resets) must run from inside the VPC. A one-off ECS task with a command override is the lightest option.

---

## 7. `create_topics.py` not in the Docker image

The ECS task override ran `python /app/scripts/create_topics.py` — but `scripts/` wasn't copied into the image, so the file didn't exist.

**Fix:** Added `COPY scripts ./scripts` to `docker/Dockerfile.python`.

**Lesson:** Any code that needs to run inside a container must be baked into the image.

---

## 8. Topic creation — no dedicated task definition for init jobs

`create_topics.py` was run by overriding the `xlrp-producer` task definition's command. It works, but a task named `producer` running a topics script is confusing.

**Decision:** Acceptable shortcut for now. Phase 3 (Terraform) will add a proper `xlrp-init` task definition.

---

## 9. ECS — `ModuleNotFoundError: No module named 'common'`

```
ModuleNotFoundError: No module named 'common'
```

`create_topics.py` imports from `common.config`. The container's working directory isn't the repo root, so Python can't find `common/`.

**Fix:** Set `PYTHONPATH=/app` in the task override:
```json
"command": ["sh", "-c", "PYTHONPATH=/app python /app/scripts/create_topics.py"]
```

**Lesson:** `PYTHONPATH=.` works locally because you run from the repo root. In a container, always use absolute paths or set `PYTHONPATH` explicitly.

---

## 10. EMR — `No module named 'yaml'`

EMR Serverless runs a bare Python 3.9. `pyyaml` and `aiokafka` aren't pre-installed. The initial `dependencies.zip` only contained source code.

**Two failed attempts before the fix:**
- Used `zip` instead of `tar czf` to create a venv archive — Spark rejected it.
- Used `spark.archives` with `PYSPARK_PYTHON` pointing into the extracted venv — the driver Python interpreter is chosen before the archive extracts, so packages were still missing.

**Fix:** `pip install pyyaml aiokafka` into a flat directory, zip it alongside the source code, pass via `--py-files`. Spark adds the zip to `sys.path` on driver and executors at startup.

**Do not bundle `boto3`.** EMR has it pre-installed. Bundling it brings `urllib3 2.x`, which uses Python 3.10 union-type syntax (`int | None`) and crashes on EMR's Python 3.9.

---

## 11. EMR — `--packages` hangs (no Maven Central access)

```
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4
```

EMR Serverless has no outbound internet access to Maven Central. Ivy starts resolving, hangs silently, and the job fails with no executor logs.

**Fix:** Pre-download the four required JARs locally, upload to S3, use `--jars`:
```
--jars s3://<bucket>/jars/spark-sql-kafka.jar,
       s3://<bucket>/jars/kafka-clients.jar,
       s3://<bucket>/jars/spark-token-provider-kafka.jar,
       s3://<bucket>/jars/commons-pool2.jar
```

JARs only need re-uploading if the Spark or Kafka version changes.

---

## 12. EMR — No network config, Kafka unreachable

```
TimeoutException: Timed out waiting for a node assignment. Call: describeTopics
```

The EMR Serverless application was created without `--network-configuration`. Workers ran in EMR's isolated default network with no route to the VPC. MSK brokers are VPC-only.

What made this hard to spot: the job reached RUNNING, executors registered, the streaming query initialized, and a checkpoint directory was created — all before the first Kafka call.

**Fix:** Delete the application, recreate with VPC subnets and the `xlrp-emr` security group:
```bash
aws emr-serverless create-application \
  --name xlrp-speed-layer \
  --type SPARK \
  --release-label emr-7.3.0 \
  --network-configuration "{\"subnetIds\":[\"<subnet-1>\",\"<subnet-2>\"],\"securityGroupIds\":[\"<sg-emr-id>\"]}" \
  --region eu-north-1
```

**Lesson:** Network config is immutable — set at creation, can't be updated. Always include it. Without it the application looks healthy until it tries to reach a VPC resource.

---

## 13. EMR — Env vars not passed to driver

`KAFKA_BOOTSTRAP` wasn't set, so `common/config.py` fell back to `localhost:9092`. The job connected to nothing and timed out.

**Fix:** Pass env vars via `applicationConfiguration` in `--configuration-overrides`:
```json
{
  "applicationConfiguration": [{
    "classification": "spark-defaults",
    "properties": {
      "spark.emr-serverless.driverEnv.APP_ENV": "prod",
      "spark.emr-serverless.driverEnv.KAFKA_BOOTSTRAP": "<msk-bootstrap>",
      "spark.emr-serverless.driverEnv.CHECKPOINT_PATH": "s3://<bucket>/checkpoints/<session>/features_dynamo",
      "spark.emr-serverless.driverEnv.FEATURES_TABLE": "features",
      "spark.emr-serverless.driverEnv.AWS_REGION": "eu-north-1"
    }
  }]
}
```

**Lesson:** ECS gets env vars from task definitions. EMR has no task definition — every env var must be in `--configuration-overrides`. See `scripts/ecs/submit-spark-job.sh`.

---

## 14. EMR — `ModuleNotFoundError: No module named 'dotenv'`

After bundling the right Python packages, the job still crashed at startup:

```
ModuleNotFoundError: No module named 'dotenv'
```

`common/config.py` called `from dotenv import load_dotenv` unconditionally. EMR doesn't have `python-dotenv`. The fix was in the local code but `dependencies.zip` on S3 was stale — it was built before the fix.

**Fix:** Guard the import and always re-upload `dependencies.zip` after any source change:
```python
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass
```

**Lesson:** EMR reads the zip from S3 at job start. Upload a fresh zip after every source change — there is no image layer caching like Docker.

---

## 15. `kafka-python` missing from production image

`create_topics.py` failed inside ECS because `kafka-python` was in `requirements-dev.txt`. The Dockerfile only installs `requirements.txt`.

**Fix:** Moved `kafka-python` to `requirements.txt`.

**Lesson:** `requirements-dev.txt` is never installed in the production image. If a script runs inside a container, its dependencies must be in `requirements.txt`.
