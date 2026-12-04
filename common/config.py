"""Central configuration for all services.

Reads every setting from environment variables. In dev, .env provides the values
and missing vars fall back to safe local defaults. In prod (APP_ENV=prod), a
missing required var raises immediately at startup — a forgotten var must never
silently fall back to localhost:9092 on AWS.

Usage:
    from common.config import KAFKA_BOOTSTRAP, CHECKPOINT_PATH, FEATURES_TABLE
"""

from __future__ import annotations

import os

from dotenv import load_dotenv

load_dotenv()

APP_ENV = os.getenv("APP_ENV", "dev")
_is_prod = APP_ENV == "prod"


def _require(name: str, default: str | None = None) -> str:
    """Return the env var value. In prod, raise if it is not set."""
    value = os.getenv(name, default if not _is_prod else None)
    if value is None:
        raise RuntimeError(
            f"[config] {name} must be set when APP_ENV=prod. "
            f"Check your ECS task definition or EMR job environment."
        )
    return value


# ── Kafka ─────────────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP = _require("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")

# ── Topics ────────────────────────────────────────────────────────────────────

TOPIC_RAW = os.getenv("TOPIC_RAW", "xrpl.raw")
TOPIC_PAYMENTS = os.getenv("TOPIC_PAYMENTS", "xrpl.payments")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "xrpl.dlq")
TOPIC_DECISIONS = os.getenv("TOPIC_DECISIONS", "xrpl.decisions")
TOPIC_ALERTS = os.getenv("TOPIC_ALERTS", "xrpl.alerts")

# ── AWS ───────────────────────────────────────────────────────────────────────

AWS_REGION = os.getenv("AWS_REGION", "eu-north-1")

# ── DynamoDB ──────────────────────────────────────────────────────────────────

FEATURES_TABLE = os.getenv("FEATURES_TABLE", "features")
DEDUP_TABLE = os.getenv("DEDUP_TABLE", "dedup")

# ── Speed layer ───────────────────────────────────────────────────────────────

# In prod, checkpoint must be an s3:// path. A missing value is caught by
# _require so the job never silently write checkpoints to /tmp on EMR.
CHECKPOINT_PATH = _require(
    "CHECKPOINT_PATH", "/tmp/speed_layer/checkpoints/features_dynamo"
)

# earliest: replay all messages from the start of the topic (dev default and
# first run on a fresh session cluster). latest: only new messages (steady-state
# prod). Only applies when no checkpoint exists for this path yet.
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")

# In prod, lose data loudly rather than silently skipping gaps.
FAIL_ON_DATA_LOSS = os.getenv("FAIL_ON_DATA_LOSS", "false" if not _is_prod else "true")

# ── Alerter ───────────────────────────────────────────────────────────────────

ALERT_RISK_LEVEL = os.getenv("ALERT_RISK_LEVEL", "critical")
