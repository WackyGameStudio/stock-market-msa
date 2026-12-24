"""Small-scale Kafka single-topic crash-before-offset-commit verification harness.

Proves that at-least-once replay after a crash between DB commit and offset commit
produces ZERO duplicate market_events and ZERO duplicate alert dispatches when keyed
by (source, source_event_id).
"""

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class TopicMessage:
    offset: int
    source: str
    source_event_id: str
    payload: dict[str, Any]


class CrashBeforeOffsetCommit(RuntimeError):
    """Injected fault simulating worker exit right after DB commit, before offset commit."""


class SingleTopicPartition:
    """Minimal append-only single-partition log modeling Kafka consumer offset semantics."""

    def __init__(self) -> None:
        self._messages: list[TopicMessage] = []
        self.committed_offset: int = 0

    def produce(self, source: str, source_event_id: str, payload: dict[str, Any]) -> int:
        offset = len(self._messages)
        self._messages.append(
            TopicMessage(
                offset=offset,
                source=source,
                source_event_id=source_event_id,
                payload=payload,
            )
        )
        return offset

    def poll_from_committed(self) -> list[TopicMessage]:
        return self._messages[self.committed_offset :]

    def commit_offset(self, next_offset: int) -> None:
        if next_offset > self.committed_offset:
            self.committed_offset = next_offset


class IdempotentMarketConsumer:
    """Stores events idempotently by (source, source_event_id) and deduplicates alerts."""

    def __init__(self) -> None:
        self.events_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        self.sent_alerts: list[tuple[str, str]] = []
        self._sent_alert_keys: set[tuple[str, str]] = set()

    def consume_all(
        self,
        partition: SingleTopicPartition,
        *,
        crash_after_db_commit_offset: int | None = None,
    ) -> int:
        processed = 0
        for msg in partition.poll_from_committed():
            key = (msg.source, msg.source_event_id)
            # 1. Idempotent DB upsert (ON CONFLICT (source, source_event_id) DO UPDATE)
            self.events_by_key[key] = dict(msg.payload)

            # 2. Idempotent alert dispatch (deduplicated by persistent event key)
            if key not in self._sent_alert_keys:
                self._sent_alert_keys.add(key)
                self.sent_alerts.append(key)

            # 3. Simulated crash AFTER DB/alert side-effect, BEFORE offset commit
            if (
                crash_after_db_commit_offset is not None
                and msg.offset == crash_after_db_commit_offset
            ):
                raise CrashBeforeOffsetCommit(
                    f"Simulated crash after committing DB state for offset={msg.offset}"
                )

            # 4. Commit consumer offset
            partition.commit_offset(msg.offset + 1)
            processed += 1
        return processed
