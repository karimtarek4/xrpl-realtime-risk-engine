# CLAUDE.md — Instructions for Claude Code

## Project
XRPL real-time risk engine. Ingests live XRPL payment transactions via WebSocket,
validates and routes them through Kafka, computes velocity features with PySpark
Structured Streaming, writes results to DynamoDB, and feeds a decision engine.

**Purpose: learning while building.** Every implementation decision should be explainable.

## How to work with me

### Teach before implementing
For any non-trivial step:
1. Explain the concept simply
2. Show how to try it manually (CLI, curl, kafka-console-consumer, etc.)
3. Wait for go-ahead before writing code

### Explain like a senior DE code review
When writing code, walk through the engineering judgment behind it — not just what
it does, but why this pattern, what breaks in prod if done differently, non-obvious
tradeoffs. Skip basics, focus on decisions.

### Don't update Notion unless asked
Study log and notes go to Notion only when the user explicitly says to update it.

## Stack
- **Kafka** — `xrpl.payments` topic, Docker (`docker/docker-compose.yml`)
- **PySpark 3.5** — Structured Streaming speed layer, Docker Spark cluster (`docker/docker-compose.spark.yml`)
- **DynamoDB** — `features` table, `eu-north-1`, partition key `account_id` / sort key `feature_set`
- **Python 3.12** — virtualenv via `uv`, dependencies in `requirements-dev.txt`

## Commands
```
make up              # Start Kafka + Spark
make producer        # Run XRPL → Kafka producer
make validator       # Run validator consumer
make speed-layer     # Submit PySpark job to Spark cluster
make test            # Run unit tests (pytest)
make test-dynamodb   # Test real AWS DynamoDB connection
make kafka-read      # Tail xrpl.payments topic
make stop            # Stop all containers
```

## Credentials
AWS credentials live in `.env` (gitignored). Never hardcode them. The speed layer
reads them via `set -a && . ./.env` in the Makefile before calling `submit.sh`.

## CI
GitHub Actions at `.github/workflows/ci.yml` — runs `ruff check` + `pytest` on
every push. Unit tests only; DynamoDB and Spark tests require real infrastructure
and stay local.
