"""Rule-based risk scorer for XRPL account velocity features.

Pure function — no I/O, no infrastructure dependencies. Loads thresholds from
a YAML config so changes to thresholds never require a code change.
"""

from __future__ import annotations

import pkgutil
from pathlib import Path

import yaml

THRESHOLDS_PATH = Path(__file__).parent / "thresholds.yml"


def load_thresholds(path: Path = THRESHOLDS_PATH) -> dict:
    # When running inside a zip (e.g. EMR --py-files), __file__ resolves to a
    # path inside the zip which can't be opened with open(). pkgutil.get_data
    # handles both regular files and zip imports transparently.
    try:
        data = pkgutil.get_data("risk_engine", "thresholds.yml")
        return yaml.safe_load(data)
    except Exception:
        with open(path) as f:
            return yaml.safe_load(f)


def score(features: dict, thresholds: dict) -> dict:
    """Score an account's velocity features against the configured thresholds.

    Args:
        features: dict with keys payment_count, total_amount_xrp,
                  unique_destinations. Any key may be missing or None
                  (e.g. token-only accounts have no total_amount_xrp).
        thresholds: loaded from thresholds.yml via load_thresholds().

    Returns:
        {
            "risk_score":   int,   # 0–6
            "risk_level":   str,   # "low" | "medium" | "high" | "critical"
            "risk_reasons": list,  # human-readable explanation per triggered rule
        }
    """
    feat_cfg = thresholds["features"]
    score_cfg = thresholds["scoring"]
    level_cfg = thresholds["risk_levels"]

    total = 0
    reasons = []

    feature_names = ["payment_count", "total_amount_xrp", "unique_destinations"]

    for name in feature_names:
        value = features.get(name)
        if value is None:
            continue

        cfg = feat_cfg[name]

        # Check high before medium — a value above high also clears medium,
        # so we only want the highest matching band per feature.
        if value > cfg["high"]:
            total += score_cfg["high_hit"]
            reasons.append(f"{name} {value} > high threshold {cfg['high']}")
        elif value > cfg["medium"]:
            total += score_cfg["medium_hit"]
            reasons.append(f"{name} {value} > medium threshold {cfg['medium']}")

    level = "low"
    # Iterate in descending order so the highest matching band wins.
    for band in ("critical", "high", "medium"):
        if total >= level_cfg[band]:
            level = band
            break

    return {
        "risk_score": total,
        "risk_level": level,
        "risk_reasons": reasons,
    }
