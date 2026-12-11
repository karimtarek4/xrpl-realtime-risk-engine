"""
Batch exploration of xrpl.payments to compute per-account velocity distributions.

Reads all messages from xrpl.payments (Kafka batch mode), computes per-account
per-10-min-window features, then prints the distribution (p50/p90/p95/p99/p99.9/max)
for each feature. Use the output to pick evidence-backed thresholds for the
scoring config.

Saves parsed payments to Parquet so re-runs skip the Kafka read.

Run:
    bash analysis/submit_explore.sh   (or: make explore)
"""

from __future__ import annotations

import os
import sys

# job.py is volume-mounted at /opt/spark/jobs inside the container.
# We import config constants from there to avoid duplicating bootstrap/topic values.
# We don't reuse parse_payments() because analysis also needs `destination`,
# which the speed-layer parse intentionally omits.
sys.path.insert(0, "/opt/spark/jobs")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.functions import (  # noqa: E402
    col,
    count,
    countDistinct,
    get_json_object,
    percentile_approx,
    window,
)
from pyspark.sql.functions import max as spark_max  # noqa: E402
from pyspark.sql.functions import sum as spark_sum  # noqa: E402
from pyspark.sql.types import DoubleType, TimestampType  # noqa: E402

from job import KAFKA_BOOTSTRAP, TOPIC  # noqa: E402

PARQUET_PATH = "/tmp/speed_layer/analysis/payments.parquet"
REPORT_PATH = "/tmp/speed_layer/analysis/distributions.txt"
WINDOW_DURATION = "10 minutes"
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("xrpl-explore-payments")
        .master(SPARK_MASTER)
        .getOrCreate()
    )


def load_payments(spark: SparkSession):
    """Read all xrpl.payments from Kafka and persist to Parquet.

    Batch mode reads from earliest to latest offset in one shot — no streaming
    state, no watermark. Parquet is written so subsequent runs read from disk
    instead of re-hitting Kafka (which has a 3-day retention window).
    """
    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    payments = (
        raw.selectExpr("CAST(value AS STRING) AS json")
        .select(
            get_json_object(col("json"), "$.account").alias("account"),
            get_json_object(col("json"), "$.event_time")
            .cast(TimestampType())
            .alias("event_time"),
            get_json_object(col("json"), "$.amount_xrp")
            .cast(DoubleType())
            .alias("amount_xrp"),
            get_json_object(col("json"), "$.destination").alias("destination"),
        )
        .filter(col("account").isNotNull() & col("event_time").isNotNull())
    )

    payments.write.mode("overwrite").parquet(PARQUET_PATH)

    # Read back from Parquet for the count — avoids re-reading Kafka.
    result = spark.read.parquet(PARQUET_PATH)
    print(f"  {result.count():,} payments saved to {PARQUET_PATH}")
    return result


def compute_window_features(payments):
    """Aggregate into tumbling 10-min windows per account.

    Tumbling (not sliding) so each event is counted exactly once — correct for
    an unbiased distribution. The speed layer uses sliding for low detection
    latency; here we want one clean sample per account per period.
    """
    return (
        payments.groupBy(
            window(col("event_time"), WINDOW_DURATION),
            col("account"),
        )
        .agg(
            count("*").alias("payment_count"),
            spark_sum("amount_xrp").alias("total_amount_xrp"),
            countDistinct("destination").alias("unique_destinations"),
        )
    )


def format_distribution(features, feature: str) -> str:
    row = features.agg(
        percentile_approx(col(feature), 0.50).alias("p50"),
        percentile_approx(col(feature), 0.90).alias("p90"),
        percentile_approx(col(feature), 0.95).alias("p95"),
        percentile_approx(col(feature), 0.99).alias("p99"),
        percentile_approx(col(feature), 0.999).alias("p999"),
        spark_max(col(feature)).alias("max"),
    ).collect()[0]

    return "\n".join([
        f"\n{'=' * 45}",
        f"  {feature}",
        f"{'=' * 45}",
        f"  p50:   {row['p50']}",
        f"  p90:   {row['p90']}",
        f"  p95:   {row['p95']}",
        f"  p99:   {row['p99']}",
        f"  p99.9: {row['p999']}",
        f"  max:   {row['max']}",
    ])


def run() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print("\nReading xrpl.payments from Kafka (batch mode)...")
    payments = load_payments(spark)

    print("\nComputing 10-min tumbling window features per account...")
    features = compute_window_features(payments)

    # Cache: the three print_distribution() calls each trigger a full aggregation.
    # Caching avoids re-scanning the Parquet file three times.
    features.cache()

    total_windows = features.count()
    total_accounts = features.select("account").distinct().count()
    print(f"  {total_windows:,} (account, window) rows across {total_accounts:,} unique accounts")

    lines = []
    for feat in ["payment_count", "total_amount_xrp", "unique_destinations"]:
        lines.append(format_distribution(features, feat))

    report = "\n".join(lines) + "\n"
    print(report)

    with open(REPORT_PATH, "w") as f:
        f.write(report)
    print(f"Report saved to {REPORT_PATH}")


if __name__ == "__main__":
    run()
