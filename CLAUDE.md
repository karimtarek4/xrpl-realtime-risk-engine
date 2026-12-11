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

### Comments and explanations
Write in plain, simple language. No jargon without explanation. If a comment needs
a second read to understand, rewrite it. Aim for the level of someone smart who
hasn't seen this tool before.

## Mentor notes

These are the engineering principles to reinforce throughout the project.
Reference them when making design decisions or reviewing code.

- **Start from the business flow, then the data flow, then the high-level design, and only then the code.**
- **Design for failure:** assume every component, network and dependency can go down.
- **At every step, ask:** "What's the worst case, and what happens to the data?"
- **Never lose data:** acknowledge or commit only after the output is durably stored.
- **Keep no critical state in local memory;** use durable, shared storage.
- **Give every record a unique ID and make writes idempotent,** so retries and duplicates are safe.
- **Plan for missing and bad data** with backfill, data quality checks, monitoring and alerting.
- **Separate buffers, long-term storage and serving;** each has its own retention.
- **Define retention, archival and recovery** for every data store.
- **Be cost-aware:** every choice has a price, so know it.
- **Every tool and every parameter needs a reason:** why this one, the alternatives, the trade-offs.
- **Match latency to the business need:** if it must react in real time, don't wait for batches to close.
- **Deploy early** and get one thing working end to end before polishing.
- **No dev shortcuts in production code;** keep dev settings behind config.
- **Keep docs and architecture diagrams in sync with the code.**
- **Know the internals of what you use** (e.g. partitions, replication, consistency), because interviewers dig there.
- **Log the problems you hit, how you fixed them and what you learned;** they're your best interview stories.

## Notion
- **TODOs:** https://app.notion.com/p/XLRP-TODO-423f9a1d143180399840ef5bc9dfddff
- **Concepts:** https://app.notion.com/p/XLRP-Concepts-Study-41bf9a1d143180faa5f0e8d948810c08
- **Problems faced:** https://app.notion.com/p/XLRP-Problems-Faced-425f9a1d1431811bbca4dc2889b1469f

Never update any of these without explicit approval.

## READMEs
Keep READMEs short and purposeful. State what the component does, why, and how to run it.
No tutorials, no restating what the code already says, no padded sections.
The analysis/README.md is the reference example for the right tone and length.

## Git
Never `git commit`, `git push`, or `git pull` unless explicitly told to.

## Commands
```
make up              # Start Kafka + Spark
make producer        # Run XRPL → Kafka producer
make validator       # Run validator consumer
make speed-layer     # Submit PySpark job to Spark cluster
make alerter         # Run risk alerter
make stop            # Stop all containers

make create-topics   # Create Kafka topics (local or MSK)
make setup-dynamodb  # Create DynamoDB tables

make kafka-raw       # Tail xrpl.raw topic
make kafka-payments  # Tail xrpl.payments topic
make kafka-alerts    # Tail xrpl.alerts topic

make test            # Run unit tests (pytest)
make test-dynamodb   # Test real AWS DynamoDB connection
```

## Credentials
AWS credentials live in `.env` (gitignored). Never hardcode them. The speed layer
reads them via `set -a && . ./.env` in the Makefile before calling `submit.sh`.

## CI
GitHub Actions at `.github/workflows/ci.yml` — runs `ruff check` + `pytest` on
every push. Unit tests only; DynamoDB and Spark tests require real infrastructure
and stay local.
