.PHONY: help kafka spark producer validator speed-layer stop test create-topics setup-dynamodb test-dynamodb kafka-raw kafka-payments kafka-alerts package-spark

# ── Infrastructure ────────────────────────────────────────────────────────────

kafka:
	docker compose -f docker/docker-compose.yml up -d

spark:
	docker compose -f docker/docker-compose.spark.yml up -d

up: kafka spark

stop:
	docker compose -f docker/docker-compose.yml down --remove-orphans
	docker compose -f docker/docker-compose.spark.yml down --remove-orphans

# ── Services ──────────────────────────────────────────────────────────────────

producer:
	python -m producers.xrpl_producer

validator:
	python -m consumers.validator.consumer

speed-layer:
	set -a && . ./.env && set +a && bash consumers/speed_layer/submit.sh

alerter:
	set -a && . ./.env && set +a && python -m risk_engine.alerter

explore:
	bash analysis/submit_explore.sh

# ── Build ─────────────────────────────────────────────────────────────────────

package-spark:
	bash scripts/package_spark_job.sh

# ── Setup ─────────────────────────────────────────────────────────────────────

create-topics:
	PYTHONPATH=. python scripts/create_topics.py

setup-dynamodb:
	PYTHONPATH=. python scripts/setup_dynamodb.py

# ── Tests ─────────────────────────────────────────────────────────────────────

test:
	pytest

test-dynamodb:
	PYTHONPATH=. python scripts/test_dynamodb.py

# ── Inspection ────────────────────────────────────────────────────────────────

kafka-raw:
	PYTHONPATH=. python scripts/tail_topic.py xrpl.raw

kafka-payments:
	PYTHONPATH=. python scripts/tail_topic.py xrpl.payments

kafka-alerts:
	PYTHONPATH=. python scripts/tail_topic.py xrpl.alerts

# ── Help ──────────────────────────────────────────────────────────────────────

help:
	@echo ""
	@echo "  make up           Start Kafka + Spark"
	@echo "  make kafka        Start Kafka only"
	@echo "  make spark        Start Spark only"
	@echo "  make stop         Stop all containers"
	@echo ""
	@echo "  make producer     Run XRPL → Kafka producer"
	@echo "  make validator    Run validator consumer"
	@echo "  make speed-layer  Submit PySpark speed layer job"
	@echo "  make explore      Run payments distribution analysis"
	@echo "  make alerter      Run risk alerter (scans DynamoDB, publishes to xrpl.alerts)"
	@echo ""
	@echo "  make create-topics  Create Kafka topics (local or MSK)"
	@echo "  make setup-dynamodb Create DynamoDB tables"
	@echo ""
	@echo "  make kafka-raw      Tail xrpl.raw from beginning"
	@echo "  make kafka-payments Tail xrpl.payments from beginning"
	@echo "  make kafka-alerts   Tail xrpl.alerts from beginning"
	@echo ""
	@echo "  make test           Run full test suite (pytest)"
	@echo "  make test-dynamodb  Test AWS DynamoDB connection"
	@echo ""
