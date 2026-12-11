# EMR Serverless — Deployment Guide

How to package and submit PySpark jobs to EMR Serverless. Lessons from the first deployment.

---

## Create the application with VPC network config

This is the most important step and must come first.

```bash
aws emr-serverless create-application \
  --name xlrp-speed-layer \
  --type SPARK \
  --release-label emr-7.3.0 \
  --network-configuration "{\"subnetIds\":[\"<subnet-1>\",\"<subnet-2>\"],\"securityGroupIds\":[\"<sg-emr-id>\"]}" \
  --region eu-north-1
```

Without `--network-configuration`, workers run in an isolated default network with no route to your VPC. MSK brokers are VPC-only. The job will reach RUNNING state and even start the streaming query before every Kafka call times out silently.

Network config is **immutable** — set at creation, can't be changed. If you forgot it: stop, delete, recreate.

---

## How EMR Serverless works

No servers to manage. You create an application (a named Spark runtime), submit jobs to it, and AWS scales workers up and back to zero. You pay only while the job is running.

The runtime is managed — you don't control it. It runs Python 3.9. You cannot assume your local environment matches.

---

## What EMR already has (do not bundle)

- `boto3` / `botocore` / `s3transfer`
- `urllib3`
- PySpark

Bundling these causes version conflicts. If you bundle `boto3`, you get `urllib3 2.x` which uses `int | None` syntax (Python 3.10+). That crashes on Python 3.9.

---

## What to bundle

Only packages EMR doesn't ship with:

```bash
pip install pyyaml aiokafka -t dist/packages/
```

Zip them into `dependencies.zip` with your source code:

```bash
zip -r dist/dependencies.zip common/ risk_engine/
cd dist/packages && zip -r ../../dist/dependencies.zip .
```

Pass via `--py-files` — Spark adds it to `sys.path` on driver and executors at startup:

```
--py-files s3://<bucket>/jobs/dependencies.zip
```

Do **not** use `spark.archives` for a venv. The archive extracts for executors at runtime, but the driver Python interpreter is chosen before extraction — your packages are still missing on the driver.

---

## Kafka JARs — no Maven Central access

EMR Serverless has no outbound internet. `--packages` triggers Ivy to download from Maven Central, which hangs silently and fails. Always pre-stage JARs in S3.

Download locally and upload once:

```bash
curl -sL -o spark-sql-kafka.jar "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.4/spark-sql-kafka-0-10_2.12-3.5.4.jar"
curl -sL -o kafka-clients.jar "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.2/kafka-clients-3.5.2.jar"
curl -sL -o spark-token-provider-kafka.jar "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.4/spark-token-provider-kafka-0-10_2.12-3.5.4.jar"
curl -sL -o commons-pool2.jar "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"

aws s3 cp spark-sql-kafka.jar s3://<bucket>/jars/spark-sql-kafka.jar
aws s3 cp kafka-clients.jar s3://<bucket>/jars/kafka-clients.jar
aws s3 cp spark-token-provider-kafka.jar s3://<bucket>/jars/spark-token-provider-kafka.jar
aws s3 cp commons-pool2.jar s3://<bucket>/jars/commons-pool2.jar
```

Re-upload only if the Spark or Kafka version changes.

---

## Environment variables

EMR has no task definition. Every env var must be passed in `--configuration-overrides`:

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

Guard `load_dotenv()` — EMR doesn't have `python-dotenv`:

```python
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass
```

---

## Reading files from inside a zip

If your code reads a file with `open(Path(__file__).parent / "file.yml")`, it will fail when the module is loaded from inside a zip — the path resolves to inside the archive, which can't be opened with `open()`. Use `pkgutil.get_data()` instead:

```python
import pkgutil
data = pkgutil.get_data("risk_engine", "thresholds.yml")
```

---

## Packaging workflow

```bash
# 1. Package
make package-spark        # → dist/job.py + dist/dependencies.zip

# 2. Upload (every time you change job logic or bundled packages)
aws s3 cp dist/job.py s3://<bucket>/jobs/job.py
aws s3 cp dist/dependencies.zip s3://<bucket>/jobs/dependencies.zip

# 3. Upload JARs (once per Spark/Kafka version change)
# ... see commands above

# 4. Submit
bash scripts/ecs/submit-spark-job.sh
```

---

## Monitoring

```bash
# Job state
aws emr-serverless get-job-run \
  --application-id <app-id> \
  --job-run-id <job-run-id> \
  --region eu-north-1 \
  --query 'jobRun.{state:state,stateDetails:stateDetails}'

# Driver logs (Python output, exceptions)
aws s3 cp s3://<bucket>/logs/applications/<app-id>/jobs/<job-run-id>/SPARK_DRIVER/stdout.gz - | gunzip
aws s3 cp s3://<bucket>/logs/applications/<app-id>/jobs/<job-run-id>/SPARK_DRIVER/stderr.gz - | gunzip
```

States: `PENDING` → `SCHEDULED` → `RUNNING` → `SUCCESS` / `FAILED`

---

## Teardown

```bash
aws emr-serverless cancel-job-run --application-id <app-id> --job-run-id <job-run-id> --region eu-north-1
aws emr-serverless stop-application --application-id <app-id> --region eu-north-1
aws emr-serverless delete-application --application-id <app-id> --region eu-north-1
```

Stop before delete. Delete stopped applications promptly — they count against the account's concurrent vCPU quota even when idle.

---

## Phase 3 improvement

Replace the zip-based packaging with a custom Docker image pushed to ECR. Build once with all packages pre-installed, point EMR at it. No zip rebuild on every package change — same pattern as ECS.
