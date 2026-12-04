# Risk Engine

Rule-based risk scoring for XRPL accounts. Scores are computed inside the speed
layer when features are written to DynamoDB. The alerter then publishes critical
accounts to Kafka.

## Components

| File | Responsibility |
|---|---|
| `thresholds.yml` | p95/p99 thresholds per feature, derived from real payment data |
| `scorer.py` | Pure function: takes a features dict, returns score + level + reasons |
| `alerter.py` | Scans DynamoDB every 60s, publishes critical accounts to `xrpl.alerts` |

## Scoring

Each feature is checked against two bands from `thresholds.yml`:

| Band | Threshold | Points |
|---|---|---|
| medium | p95 | +1 |
| high | p99 | +2 |

Total score maps to a risk level: `low` (0) · `medium` (≥1) · `high` (≥3) · `critical` (≥5).

Scores are written to the DynamoDB `features` table alongside the velocity features
by the speed layer (`consumers/speed_layer/job.py`).

## Alerter

Runs as a long-lived process. Each cycle:
1. Scans `features` table for `risk_level == "critical"` with no `alerted_at`
2. Publishes each account to `xrpl.alerts` (key: `account_id`)
3. Stamps `alerted_at` on the DynamoDB item — the item is never re-alerted

```bash
make alerter
```

## Tests

```bash
pytest tests/unit/risk_engine/
```
