"""Optional Kafka/Redpanda adapter implementing IngestBroker Protocol.

Uses an injectable async transport so contracts can be verified without a JVM broker,
and lazily imports aiokafka when connected to a real Kafka/Redpanda cluster.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from core.collectors.queue_writer import RawQueueRecord


class KafkaTransport(Protocol):
    async def send(self, topic: str, key: str, value: bytes) -> None: ...

    async def poll(self, topic: str, *, max_records: int) -> list[tuple[int, bytes]]: ...

    async def commit(self, topic: str, offset: int) -> None: ...


@dataclass(frozen=True, slots=True)
class KafkaEnvelope:
    offset: int
    topic: str
    source: str
    source_event_id: str
    payload_json: dict[str, Any]
    trace_id: str


class KafkaIngestBroker:
    """Implements IngestBroker contract over Kafka/Redpanda topic partitions."""

    def __init__(
        self,
        *,
        transport: KafkaTransport,
        topic: str = "market.raw_events",
    ) -> None:
        self._transport = transport
        self._topic = topic
        self.dlq_records: list[tuple[int, str]] = []

    async def publish(self, session: AsyncSession, records: Sequence[RawQueueRecord]) -> int:
        del session
        sent = 0
        for rec in records:
            key = f"{rec.source}:{rec.source_event_id}"
            body = json.dumps(
                {
                    "source": rec.source,
                    "source_event_id": rec.source_event_id,
                    "payload_json": rec.payload_json,
                    "trace_id": str(rec.trace_id),
                },
                ensure_ascii=False,
            ).encode("utf-8")
            await self._transport.send(self._topic, key, body)
            sent += 1
        return sent

    async def claim(
        self,
        session: AsyncSession,
        *,
        sources: tuple[str, ...] | None,
        batch_size: int,
    ) -> list[KafkaEnvelope]:
        del session
        raw_items = await self._transport.poll(self._topic, max_records=batch_size)
        envelopes: list[KafkaEnvelope] = []
        allowed = set(sources) if sources is not None else None
        for offset, payload_bytes in raw_items:
            data = json.loads(payload_bytes.decode("utf-8"))
            src = str(data["source"])
            if allowed is not None and src not in allowed:
                continue
            envelopes.append(
                KafkaEnvelope(
                    offset=offset,
                    topic=self._topic,
                    source=src,
                    source_event_id=str(data["source_event_id"]),
                    payload_json=dict(data["payload_json"]),
                    trace_id=str(data["trace_id"]),
                )
            )
        return envelopes

    async def ack(
        self,
        session: AsyncSession,
        message_id: int,
        *,
        processed_at: datetime,
    ) -> None:
        del session, processed_at
        await self._transport.commit(self._topic, message_id + 1)

    async def nack(
        self,
        session: AsyncSession,
        message_id: int,
        *,
        reason: str,
        processed_at: datetime,
    ) -> None:
        del session, processed_at
        self.dlq_records.append((message_id, reason))
        await self._transport.commit(self._topic, message_id + 1)
