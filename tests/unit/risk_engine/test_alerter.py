"""Tests for risk_engine/alerter.py"""

from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

import boto3
import pytest
from moto import mock_aws

from risk_engine.alerter import _build_alert, _mark_alerted, _run_once, _scan_unalerted

REGION = "eu-north-1"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_table():
    """Create an in-memory moto DynamoDB features table."""
    dynamodb = boto3.resource("dynamodb", region_name=REGION)
    table = dynamodb.create_table(
        TableName="features",
        KeySchema=[
            {"AttributeName": "account_id", "KeyType": "HASH"},
            {"AttributeName": "feature_set", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "account_id", "AttributeType": "S"},
            {"AttributeName": "feature_set", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    return table


def _item(account_id="rABC", risk_level="critical", alerted=False, payment_count=100):
    item = {
        "account_id": account_id,
        "feature_set": "rt",
        "risk_level": risk_level,
        "risk_score": Decimal("6"),
        "risk_reasons": ["payment_count 100 > high threshold 59"],
        "payment_count": Decimal(str(payment_count)),
        "total_amount_xrp": "95000.0",
        "window_start": "2026-12-01T10:00:00+00:00",
        "window_end": "2026-12-01T10:10:00+00:00",
        "expires_at": Decimal("9999999999"),
    }
    if alerted:
        item["alerted_at"] = "2026-12-01T10:05:00.000Z"
    return item


def _make_producer():
    producer = MagicMock()
    producer.send = AsyncMock()
    producer.flush = AsyncMock()
    return producer


# ---------------------------------------------------------------------------
# _scan_critical
# ---------------------------------------------------------------------------


@mock_aws
def test_scan_unalerted_returns_matching_level():
    table = _make_table()
    table.put_item(Item=_item("rABC", risk_level="critical", alerted=False))
    table.put_item(Item=_item("rDEF", risk_level="critical", alerted=False))

    result = _scan_unalerted(table, "critical")
    assert len(result) == 2


@mock_aws
def test_scan_unalerted_skips_already_alerted():
    table = _make_table()
    table.put_item(Item=_item("rABC", risk_level="critical", alerted=True))

    result = _scan_unalerted(table, "critical")
    assert result == []


@mock_aws
def test_scan_unalerted_skips_other_levels():
    table = _make_table()
    table.put_item(Item=_item("rABC", risk_level="high", alerted=False))
    table.put_item(Item=_item("rDEF", risk_level="medium", alerted=False))
    table.put_item(Item=_item("rGHI", risk_level="low", alerted=False))

    result = _scan_unalerted(table, "critical")
    assert result == []


@mock_aws
def test_scan_unalerted_works_for_medium_level():
    table = _make_table()
    table.put_item(Item=_item("rABC", risk_level="medium", alerted=False))
    table.put_item(Item=_item("rDEF", risk_level="critical", alerted=False))

    result = _scan_unalerted(table, "medium")
    assert len(result) == 1
    assert result[0]["account_id"] == "rABC"


# ---------------------------------------------------------------------------
# _build_alert
# ---------------------------------------------------------------------------


def test_build_alert_converts_decimals():
    item = _item()
    alert = _build_alert(item, "2026-12-01T10:05:00.000Z")

    assert isinstance(alert["risk_score"], int)
    assert isinstance(alert["payment_count"], int)
    assert alert["risk_level"] == "critical"
    assert alert["alerted_at"] == "2026-12-01T10:05:00.000Z"


def test_build_alert_omits_missing_total_amount_xrp():
    item = _item()
    del item["total_amount_xrp"]
    alert = _build_alert(item, "2026-12-01T10:05:00.000Z")

    assert "total_amount_xrp" not in alert


# ---------------------------------------------------------------------------
# _mark_alerted
# ---------------------------------------------------------------------------


@mock_aws
def test_mark_alerted_sets_alerted_at():
    table = _make_table()
    table.put_item(Item=_item("rABC", alerted=False))

    _mark_alerted(table, "rABC", "rt", "2026-12-01T10:05:00.000Z")

    result = table.get_item(Key={"account_id": "rABC", "feature_set": "rt"})
    assert result["Item"]["alerted_at"] == "2026-12-01T10:05:00.000Z"


# ---------------------------------------------------------------------------
# _run_once
# ---------------------------------------------------------------------------


async def test_run_once_publishes_critical_items():
    with mock_aws():
        table = _make_table()
        table.put_item(Item=_item("rABC", risk_level="critical"))
        table.put_item(Item=_item("rDEF", risk_level="critical"))
        producer = _make_producer()

        count = await _run_once(table, producer)

        assert count == 2
        assert producer.send.await_count == 2
        assert producer.flush.await_count == 2


async def test_run_once_marks_items_as_alerted():
    with mock_aws():
        table = _make_table()
        table.put_item(Item=_item("rABC", risk_level="critical"))
        producer = _make_producer()

        await _run_once(table, producer)

        result = table.get_item(Key={"account_id": "rABC", "feature_set": "rt"})
        assert "alerted_at" in result["Item"]


async def test_run_once_skips_non_critical():
    with mock_aws():
        table = _make_table()
        table.put_item(Item=_item("rABC", risk_level="high"))
        producer = _make_producer()

        count = await _run_once(table, producer)

        assert count == 0
        producer.send.assert_not_awaited()


async def test_run_once_returns_zero_when_nothing_to_alert():
    with mock_aws():
        table = _make_table()
        producer = _make_producer()

        count = await _run_once(table, producer)

        assert count == 0


async def test_run_once_sends_to_correct_topic():
    with mock_aws():
        table = _make_table()
        table.put_item(Item=_item("rABC", risk_level="critical"))
        producer = _make_producer()

        await _run_once(table, producer)

        args, kwargs = producer.send.call_args
        assert args[0] == "xrpl.alerts"
        assert kwargs["key"] == "rABC"
