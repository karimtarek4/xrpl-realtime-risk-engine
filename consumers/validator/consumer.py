"""Validator consumer: reads xrpl.raw, validates, routes to xrpl.payments or xrpl.dlq."""

import asyncio
import json
import logging
import os
from datetime import datetime, timedelta, timezone

import boto3
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from dotenv import load_dotenv

from .validator import InvalidPayment, ValidPayment, validate

load_dotenv()

log = logging.getLogger(__name__)

TOPIC_RAW = "xrpl.raw"
TOPIC_PAYMENTS = "xrpl.payments"
TOPIC_DLQ = "xrpl.dlq"
DEDUP_TTL_HOURS = 24


def _now_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _get_dedup_table():
    dynamodb = boto3.resource(
        "dynamodb",
        region_name=os.getenv("AWS_REGION", "eu-north-1"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    )
    return dynamodb.Table("dedup")


def _build_payment(valid: ValidPayment) -> dict:
    return {
        **valid.envelope,
        "account": valid.account,
        "destination": valid.destination,
        "amount_xrp": valid.amount_xrp,
        "amount_token": valid.amount_token,
    }


def _build_dlq(invalid: InvalidPayment) -> dict:
    return {
        "reason_code": invalid.reason_code,
        "stage": "validator",
        "failed_at": _now_utc(),
        "original": invalid.envelope,
    }


def _is_duplicate(table, event_id: str) -> bool:
    """Return True if event_id already exists in the dedup table."""
    response = table.get_item(Key={"event_id": event_id})
    return "Item" in response


def _mark_processed(table, event_id: str) -> None:
    """Write event_id to the dedup table with a 24h TTL."""
    expires_at = int(
        (datetime.now(timezone.utc) + timedelta(hours=DEDUP_TTL_HOURS)).timestamp()
    )
    table.put_item(Item={"event_id": event_id, "expires_at": expires_at})


async def run(bootstrap_servers: str = "localhost:9092", group_id: str = "validator"):
    consumer = AIOKafkaConsumer(
        TOPIC_RAW,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode()),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        enable_idempotence=True,
        acks="all",
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode() if k else None,
    )
    dedup_table = _get_dedup_table()

    await consumer.start()
    await producer.start()
    log.info("Validator consumer started. Reading from %s", TOPIC_RAW)

    try:
        async for msg in consumer:
            envelope = msg.value
            event_id = envelope.get("event_id")

            if not event_id:
                log.warning("Received envelope with no event_id, skipping")
                continue

            if _is_duplicate(dedup_table, event_id):
                log.debug("Duplicate event_id %s, skipping", event_id)
                await consumer.commit()
                continue

            result = validate(envelope)

            if isinstance(result, ValidPayment):
                payment = _build_payment(result)
                await producer.send(TOPIC_PAYMENTS, value=payment, key=result.account)
                log.debug("Routed %s → %s", event_id, TOPIC_PAYMENTS)
            else:
                dlq_msg = _build_dlq(result)
                headers = [("reason_code", result.reason_code.encode())]
                await producer.send(
                    TOPIC_DLQ, value=dlq_msg, key=event_id, headers=headers
                )
                log.debug(
                    "Routed %s → %s (%s)", event_id, TOPIC_DLQ, result.reason_code
                )

            # flush: wait for broker ack before marking processed
            # mark_processed: durable dedup record survives restarts
            # commit: only advance offset after everything is durable
            await producer.flush()
            _mark_processed(dedup_table, event_id)
            await consumer.commit()

    finally:
        await consumer.stop()
        await producer.stop()
        log.info("Validator consumer stopped.")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    asyncio.run(run())
