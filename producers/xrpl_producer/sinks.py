from __future__ import annotations

"""Layer 5: Sinks. Publish enveloped messages to durable storage.

`sink_messages()` wraps Layer 3 (Supervisor). It envelopes each message and
sends it to a configured sink (MessageSink implementation).

Sinks are pluggable: FileSystemSink for testing/dev, KafkaProducerSink for
production.
"""

import json
import logging
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Callable
from typing import Any

import websockets
from aiokafka import AIOKafkaProducer

from common.config import KAFKA_BOOTSTRAP, TOPIC_RAW
from .envelope import EnvelopeError, build_envelope
from .supervisor import supervise_stream

log = logging.getLogger(__name__)


class MessageSink(ABC):
    """Abstract base for message sinks."""

    @abstractmethod
    async def send(self, message: dict[str, Any]) -> None:
        """Send an enveloped message to storage.

        Args:
            message: envelope dict with event_id, event_time, received_at, ledger_index, ingest_mode, payload

        Raises:
            SinkError: if send fails (caller decides retry strategy)
        """


class FileSystemSink(MessageSink):
    """Write enveloped messages as JSON lines to a file."""

    def __init__(self, file_path: str | None = None):
        """
        Args:
            file_path: path to write JSON lines to. If None, write to stdout.
        """
        self.file_path = file_path
        self.file = None
        self.message_count = 0

    async def __aenter__(self):
        """Open file on entry."""
        if self.file_path:
            self.file = open(self.file_path, "a")  # noqa: ASYNC230 SIM115
        return self

    async def __aexit__(self, *args):
        """Close file on exit."""
        if self.file:
            self.file.close()

    async def send(self, message: dict[str, Any]) -> None:
        """Write message as JSON line."""
        line = json.dumps(message)
        if self.file:
            self.file.write(line + "\n")
        else:
            print(line)
        self.message_count += 1


class KafkaProducerSink(MessageSink):
    """Publish enveloped messages to xrpl.raw with idempotent delivery."""

    def __init__(
        self, bootstrap_servers: str = KAFKA_BOOTSTRAP, topic: str = TOPIC_RAW
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def __aenter__(self):
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            enable_idempotence=True,
            acks="all",
            value_serializer=lambda v: json.dumps(v).encode(),
            key_serializer=lambda k: k.encode() if k else None,
        )
        await self._producer.start()
        return self

    async def __aexit__(self, *args):
        if self._producer:
            await self._producer.stop()

    async def send(self, message: dict[str, Any]) -> None:
        await self._producer.send(self.topic, value=message, key=message["event_id"])


async def sink_messages(
    sink: MessageSink,
    url: str = "wss://s1.ripple.com",
    connect: Callable[..., Any] = websockets.connect,
    ingest_mode: str = "live",
) -> AsyncIterator[dict[str, Any]]:
    """Receive messages from XRPL, envelope them, send to sink.

    Wraps Layer 3 (Supervisor). Takes raw messages, builds envelopes, sends
    to sink. Yields envelopes so caller can track what was sent.

    Args:
        sink: MessageSink implementation (FileSystemSink, KafkaProducerSink, etc.)
        url: XRPL WebSocket endpoint
        connect: injectable connection function (for testing)
        ingest_mode: "live" or "backfill"

    Yields:
        Envelope dict (event_id, event_time, received_at, ledger_index, ingest_mode, payload)

    Raises:
        EnvelopeError: if message cannot be enveloped (caller decides to skip or DLQ)
    """
    async for received in supervise_stream(url, connect):
        if received.message.get("type") != "transaction":
            continue
        try:
            envelope = build_envelope(
                received.message, received.received_at, ingest_mode
            )
            await sink.send(envelope)
            log.info("sent %s", envelope.get("event_id"))
            yield envelope
        except EnvelopeError as e:
            log.warning("skipping unenvelopable message: %s", e)
            # TODO: send to DLQ instead of skipping (Batch 3)
