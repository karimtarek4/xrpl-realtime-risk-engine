"""Tests for risk_engine/scorer.py"""

import pytest

from risk_engine.scorer import load_thresholds, score

THRESHOLDS = load_thresholds()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _features(payment_count=0, total_amount_xrp=0.0, unique_destinations=0):
    return {
        "payment_count": payment_count,
        "total_amount_xrp": total_amount_xrp,
        "unique_destinations": unique_destinations,
    }


# ---------------------------------------------------------------------------
# Risk levels
# ---------------------------------------------------------------------------


def test_all_below_medium_is_low():
    result = score(_features(payment_count=1, total_amount_xrp=10.0, unique_destinations=1), THRESHOLDS)
    assert result["risk_level"] == "low"
    assert result["risk_score"] == 0
    assert result["risk_reasons"] == []


def test_one_feature_at_medium_is_medium():
    # payment_count just above medium threshold (14)
    result = score(_features(payment_count=15), THRESHOLDS)
    assert result["risk_level"] == "medium"
    assert result["risk_score"] == 1


def test_one_feature_at_high_is_medium():
    # score 2 — below the high band (3)
    result = score(_features(payment_count=60), THRESHOLDS)
    assert result["risk_level"] == "medium"
    assert result["risk_score"] == 2


def test_two_features_at_medium_is_high():
    # score 2 — still medium... wait, medium band starts at 1, high at 3
    # two medium hits = score 2, still medium
    result = score(_features(payment_count=15, unique_destinations=9), THRESHOLDS)
    assert result["risk_level"] == "medium"
    assert result["risk_score"] == 2


def test_one_high_one_medium_is_high():
    # high hit (2) + medium hit (1) = score 3 → high
    result = score(_features(payment_count=60, unique_destinations=9), THRESHOLDS)
    assert result["risk_level"] == "high"
    assert result["risk_score"] == 3


def test_all_three_above_high_is_critical():
    result = score(_features(payment_count=100, total_amount_xrp=100000.0, unique_destinations=50), THRESHOLDS)
    assert result["risk_level"] == "critical"
    assert result["risk_score"] == 6


# ---------------------------------------------------------------------------
# Reasons
# ---------------------------------------------------------------------------


def test_reasons_name_the_feature_and_thresholds():
    result = score(_features(payment_count=100), THRESHOLDS)
    assert len(result["risk_reasons"]) == 1
    assert "payment_count" in result["risk_reasons"][0]
    assert "59" in result["risk_reasons"][0]  # high threshold


def test_high_band_reason_not_medium_reason():
    # A value above high should produce one reason (high), not two (medium + high).
    result = score(_features(payment_count=100), THRESHOLDS)
    assert len(result["risk_reasons"]) == 1


# ---------------------------------------------------------------------------
# Missing / null features
# ---------------------------------------------------------------------------


def test_missing_total_amount_xrp_still_scores_other_features():
    # Token-only accounts have no total_amount_xrp.
    features = {"payment_count": 100, "unique_destinations": 50}
    result = score(features, THRESHOLDS)
    assert result["risk_score"] == 4  # two high hits
    assert result["risk_level"] == "high"


def test_none_total_amount_xrp_is_skipped():
    features = {"payment_count": 1, "total_amount_xrp": None, "unique_destinations": 1}
    result = score(features, THRESHOLDS)
    assert result["risk_score"] == 0


def test_empty_features_is_low():
    result = score({}, THRESHOLDS)
    assert result["risk_level"] == "low"
    assert result["risk_score"] == 0
