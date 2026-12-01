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

## Notion
- **TODOs:** https://app.notion.com/p/XLRP-TODO-423f9a1d143180399840ef5bc9dfddff
- **Concepts:** https://app.notion.com/p/XLRP-Concepts-Study-41bf9a1d143180faa5f0e8d948810c08
- **Problems faced:** https://app.notion.com/p/XLRP-Problems-Faced-425f9a1d1431811bbca4dc2889b1469f

Never update any of these without explicit approval.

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
