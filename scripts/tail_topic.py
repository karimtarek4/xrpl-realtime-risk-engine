"""Tail messages from a Kafka topic and pretty-print them.

Usage:
    python scripts/tail_topic.py <topic>
    python scripts/tail_topic.py xrpl.payments
    python scripts/tail_topic.py xrpl.alerts
    python scripts/tail_topic.py xrpl.raw

Works against local Kafka and MSK — just set KAFKA_BOOTSTRAP.
"""

import json
import sys

from kafka import KafkaConsumer

from common.config import KAFKA_BOOTSTRAP


def main():
    if len(sys.argv) < 2:
        print("Usage: python scripts/tail_topic.py <topic>")
        sys.exit(1)

    topic = sys.argv[1]
    print(f"\nTailing {topic} from {KAFKA_BOOTSTRAP} (Ctrl+C to stop)...\n")

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="latest",
        group_id=None,
    )

    try:
        for msg in consumer:
            value = json.loads(msg.value.decode())
            print(json.dumps(value, indent=2))
            print("─" * 60)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
