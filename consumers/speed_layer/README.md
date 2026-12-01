# Speed Layer

PySpark Structured Streaming job that computes real-time velocity features and risk scores per XRPL account.

## What it does

Reads validated payment events from `xrpl.payments`, aggregates them into **sliding 10-minute windows** (1-minute slide) per account, scores each account against risk thresholds, and writes results to DynamoDB.

**Output per row:**
```json
{
  "account_id": "rUjfTQpvBr6wsGGxMw6sRmRQGG76nvp8Ln",
  "feature_set": "rt",
  "payment_count": 22,
  "total_amount_xrp": "5519.53",
  "window_start": "2026-11-14T14:50:00+00:00",
  "window_end": "2026-11-14T15:00:00+00:00",
  "expires_at": 1731603600,
  "risk_score": 2,
  "risk_level": "medium",
  "risk_reasons": ["payment_count 22 > medium threshold 14"]
}
```

- `payment_count` / `total_amount_xrp` — velocity features for the window
- `risk_score`, `risk_level`, `risk_reasons` — output of `risk_engine/scorer.py`
- `expires_at` — DynamoDB TTL; items auto-delete after 2 hours

## Data flow

```
xrpl.payments (Kafka)
    → parse: account, event_time (Timestamp), amount_xrp
    → withWatermark("event_time", "2 min")
    → groupBy(sliding window 10 min / 1 min slide, account)
    → agg(count, sum)
    → score(features, thresholds) → risk_score, risk_level, risk_reasons
    → DynamoDB features table  (partition: account_id, sort: "rt", TTL: now+2h)
```

### Why sliding, not tumbling?

A tumbling window would wait the full 10 minutes before emitting. With a **sliding** window (10 min size, 1 min slide), each event falls into 10 overlapping windows — the earliest closes ~1 min after the event. Combined with the 2-min watermark, detection latency is **~3 minutes** instead of ~12.

## Run

Start the stack first if not already up:
```bash
make up
```

Submit the job:
```bash
make speed-layer
```

The job runs indefinitely (`awaitTermination()`). Stop it by killing the process or stopping the container.

## DynamoDB table

Partition key: `account_id` (string)  
Sort key: `feature_set` (string, always `"rt"`)  
TTL attribute: `expires_at`

Create the table (idempotent):
```bash
make setup-dynamodb
```

## Production swap

| What | Dev | Production |
|---|---|---|
| DynamoDB credentials | `.env` file | IAM role on EMR |
| Kafka bootstrap | `kafka:29092` | MSK broker endpoint |
| Checkpoint path | `/tmp/speed_layer/checkpoints/` | `s3://...` |
| `startingOffsets` | `earliest` | `latest` |
