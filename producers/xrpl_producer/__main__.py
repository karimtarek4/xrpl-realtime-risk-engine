"""Entrypoint for the XRPL producer service.

Run:
    python -m producers.xrpl_producer          # dev (reads KAFKA_BOOTSTRAP from .env)
    make producer
"""

import asyncio
import logging

from common.config import KAFKA_BOOTSTRAP, TOPIC_RAW

from .sinks import KafkaProducerSink, sink_messages


async def main() -> None:
    async with KafkaProducerSink(KAFKA_BOOTSTRAP, TOPIC_RAW) as sink:
        async for _ in sink_messages(sink):
            pass


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main())
