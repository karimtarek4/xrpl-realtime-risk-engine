# Speed Layer

PySpark Structured Streaming job that computes real-time velocity features per XRPL account.

## What it does

Reads validated payment events from `xrpl.payments`, aggregates them into **sliding 10-minute windows** (1-minute slide) per account, and writes results to DynamoDB.

**Output per row:**
```json
{
  "account_id": "rUjfTQpvBr6wsGGxMw6sRmRQGG76nvp8Ln",
  "feature_set": "rt",
  "payment_count": 22,
  "total_amount_xrp": "5519.53",
  "window_start": "2026-11-14T14:50:00+00:00",
  "window_end": "2026-11-14T15:00:00+00:00",
  "expires_at": 1731603600
}
```

- `payment_count` — how many payments the account sent in the window
- `total_amount_xrp` — total XRP moved; omitted for token-only payments (DynamoDB rejects null)
- `expires_at` — Unix timestamp for DynamoDB TTL; items auto-delete after 2 hours

## Data flow

```
xrpl.payments (Kafka)
    → parse: account, event_time (Timestamp), amount_xrp
    → withWatermark("event_time", "2 min")
    → groupBy(sliding window 10 min / 1 min slide, account)
    → agg(count, sum)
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

This runs `bash consumers/speed_layer/submit.sh`, which:
1. Passes AWS credentials from `.env` into the container via `docker exec -e`
2. Runs `spark-submit` with the Kafka connector via `--packages`

`job.py` is available inside the container at `/opt/spark/jobs/job.py` via the volume mount in `docker-compose.spark.yml` (`consumers/speed_layer → /opt/spark/jobs`).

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
| DynamoDB endpoint | LocalStack or real AWS via `.env` | IAM role on EMR — remove `endpoint_url` and credential env vars |
| Kafka bootstrap | `kafka:29092` | MSK broker endpoint |
| Checkpoint path | `/tmp/speed_layer/checkpoints/` | `s3://...` |
| `startingOffsets` | `earliest` | `latest` |
| `MAX_BATCHES` cap | 20 | remove — use `.awaitTermination()` |

## Concepts

Watermark, event_time vs received_at, sliding vs tumbling windows → **Notion: XRPL Study Log**
