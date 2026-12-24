import asyncio
import contextlib
import logging
from dataclasses import dataclass

import asyncpg

logger = logging.getLogger(__name__)

MARKET_EVENTS_CHANNEL = "market_events_ch"


@dataclass(slots=True)
class SubscriberState:
    queue: asyncio.Queue[int]
    overflowed: bool = False


class EventStreamHub:
    """Single PostgreSQL LISTEN listener fanning out event IDs to SSE subscribers."""

    def __init__(
        self,
        database_url: str,
        channel: str = MARKET_EVENTS_CHANNEL,
        *,
        max_queue_size: int = 256,
    ) -> None:
        self._dsn = database_url.replace("postgresql+asyncpg://", "postgresql://")
        self._channel = channel
        self._max_queue_size = max_queue_size
        self._subscribers: dict[asyncio.Queue[int], SubscriberState] = {}
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def subscribe(self) -> asyncio.Queue[int]:
        queue: asyncio.Queue[int] = asyncio.Queue(maxsize=self._max_queue_size)
        self._subscribers[queue] = SubscriberState(queue=queue, overflowed=False)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[int]) -> None:
        self._subscribers.pop(queue, None)

    def consume_overflow(self, queue: asyncio.Queue[int]) -> bool:
        state = self._subscribers.get(queue)
        if state is None or not state.overflowed:
            return False
        state.overflowed = False
        return True

    def publish(self, event_id: int) -> None:
        for state in tuple(self._subscribers.values()):
            queue = state.queue
            if queue.full():
                state.overflowed = True
                with contextlib.suppress(asyncio.QueueEmpty):
                    queue.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(event_id)

    def _on_notify(
        self,
        _conn: asyncpg.Connection,
        _pid: int,
        _channel: str,
        payload: str,
    ) -> None:
        try:
            event_id = int(payload.strip())
        except ValueError:
            logger.warning("Ignoring non-integer NOTIFY payload: %r", payload)
            return
        self.publish(event_id)

    async def _listen_loop(self) -> None:
        backoff = 1.0
        while not self._stop_event.is_set():
            conn: asyncpg.Connection | None = None
            try:
                conn = await asyncpg.connect(self._dsn)
                await conn.add_listener(self._channel, self._on_notify)
                logger.info("SSE hub listening on PostgreSQL channel %s", self._channel)
                backoff = 1.0
                await self._stop_event.wait()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "SSE hub LISTEN connection error; retrying in %.1fs (%s)",
                    backoff,
                    type(exc).__name__,
                )
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=backoff)
                backoff = min(backoff * 2, 15.0)
            finally:
                if conn is not None:
                    with contextlib.suppress(Exception):
                        await conn.remove_listener(self._channel, self._on_notify)
                    with contextlib.suppress(Exception):
                        await conn.close()

    async def start(self) -> None:
        if self._task is not None:
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._listen_loop())

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
