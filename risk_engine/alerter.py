"""Alerter: scans DynamoDB for critical-risk accounts and publishes to xrpl.alerts.

Runs every 60 seconds. Only publishes each account once — alerted_at is written
to the DynamoDB item after a successful publish, so the item is never re-alerted.

At-least-once guarantee: if the process crashes after publish but before the
DynamoDB update, the item gets re-alerted on the next run. Acceptable for v1.

Run:
    make alerter
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone

import boto3
from aiokafka import AIOKafkaProducer
from boto3.dynamodb.conditions import Attr
from dotenv import load_dotenv

load_dotenv()

log = logging.getLogger(__name__)

TOPIC_ALERTS = "xrpl.alerts"
SCAN_INTERVAL = 60
MIN_RISK_LEVEL = os.getenv("ALERT_RISK_LEVEL", "critical")


def _now_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _get_features_table():
    dynamodb = boto3.resource(
        "dynamodb",
        region_name=os.getenv("AWS_REGION", "eu-north-1"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    )
    return dynamodb.Table("features")


def _scan_unalerted(table, risk_level: str) -> list:
    """Return all items at the given risk level that have not yet been alerted."""
    result = table.scan(
        FilterExpression=Attr("risk_level").eq(risk_level) & Attr("alerted_at").not_exists()
    )
    return result["Items"]


def _build_alert(item: dict, alerted_at: str) -> dict:
    alert = {
        "account_id": item["account_id"],
        "risk_score": int(item["risk_score"]),
        "risk_level": item["risk_level"],
        "risk_reasons": list(item["risk_reasons"]),
        "payment_count": int(item["payment_count"]),
        "window_start": item["window_start"],
        "window_end": item["window_end"],
        "alerted_at": alerted_at,
    }
    if "total_amount_xrp" in item:
        alert["total_amount_xrp"] = str(item["total_amount_xrp"])
    return alert


def _mark_alerted(table, account_id: str, feature_set: str, alerted_at: str) -> None:
    """Stamp alerted_at on the DynamoDB item so it is never re-published."""
    table.update_item(
        Key={"account_id": account_id, "feature_set": feature_set},
        UpdateExpression="SET alerted_at = :ts",
        ExpressionAttributeValues={":ts": alerted_at},
    )


async def _run_once(table, producer, risk_level: str = MIN_RISK_LEVEL) -> int:
    """Scan, publish, mark. Returns the number of alerts sent."""
    items = _scan_unalerted(table, risk_level)
    if not items:
        return 0

    alerted_at = _now_utc()
    for item in items:
        alert = _build_alert(item, alerted_at)
        await producer.send(TOPIC_ALERTS, value=alert, key=item["account_id"])
        await producer.flush()
        _mark_alerted(table, item["account_id"], item["feature_set"], alerted_at)
        log.info("Alert sent: %s score=%s", item["account_id"], item["risk_score"])

    return len(items)


async def run(bootstrap_servers: str = "localhost:9092", risk_level: str = MIN_RISK_LEVEL):
    table = _get_features_table()
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode() if k else None,
    )

    await producer.start()
    log.info("Alerter started. Scanning every %ds for risk_level=%s.", SCAN_INTERVAL, risk_level)

    try:
        while True:
            count = await _run_once(table, producer, risk_level)
            if count:
                log.info("Sent %d alert(s) this cycle.", count)
            await asyncio.sleep(SCAN_INTERVAL)
    finally:
        await producer.stop()
        log.info("Alerter stopped.")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(run())
