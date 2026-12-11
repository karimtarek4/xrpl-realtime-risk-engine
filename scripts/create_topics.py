"""Create all Kafka topics for the XRPL risk engine.

Idempotent — safe to run multiple times, skips topics that already exist.
Run once before starting the pipeline (local or MSK):

    python scripts/create_topics.py

On AWS, point KAFKA_BOOTSTRAP at the MSK bootstrap endpoint before running.
"""

import sys

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from common.config import KAFKA_BOOTSTRAP

# Retention values match the local Docker setup.
# 7 days for raw/decisions/alerts, 3 days for payments, 14 days for DLQ.
TOPICS = [
    NewTopic("xrpl.raw",       num_partitions=3, replication_factor=1, topic_configs={"retention.ms": "604800000"}),
    NewTopic("xrpl.payments",  num_partitions=3, replication_factor=1, topic_configs={"retention.ms": "259200000"}),
    NewTopic("xrpl.dlq",       num_partitions=3, replication_factor=1, topic_configs={"retention.ms": "1209600000"}),
    NewTopic("xrpl.decisions", num_partitions=3, replication_factor=1, topic_configs={"retention.ms": "604800000"}),
    NewTopic("xrpl.alerts",    num_partitions=3, replication_factor=1, topic_configs={"retention.ms": "604800000"}),
]


def main():
    print(f"\nConnecting to Kafka at {KAFKA_BOOTSTRAP}...")
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)

    try:
        created = []
        skipped = []

        for topic in TOPICS:
            try:
                admin.create_topics([topic])
                created.append(topic.name)
                print(f"  ✓ created  {topic.name}")
            except TopicAlreadyExistsError:
                skipped.append(topic.name)
                print(f"  - exists   {topic.name}")

        print(f"\n✓ Done — created: {len(created)}, already existed: {len(skipped)}\n")
    finally:
        admin.close()


if __name__ == "__main__":
    main()
