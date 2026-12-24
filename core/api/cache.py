"""Optional TTL response cache with InMemory default and lazy Redis adapter."""

import asyncio
import contextlib
import time
from typing import Protocol


class ResponseCache(Protocol):
    async def get(self, key: str) -> str | None: ...

    async def set(self, key: str, value: str, *, ttl_seconds: int = 60) -> None: ...

    async def close(self) -> None: ...


class InMemoryTTLCache:
    """Zero-dependency bounded TTL cache for single-node API deployments."""

    def __init__(self, *, max_entries: int = 256) -> None:
        self._max_entries = max_entries
        self._store: dict[str, tuple[float, str]] = {}
        self._lock = asyncio.Lock()

    async def get(self, key: str) -> str | None:
        now = time.monotonic()
        async with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return None
            expires_at, value = entry
            if now >= expires_at:
                self._store.pop(key, None)
                return None
            return value

    async def set(self, key: str, value: str, *, ttl_seconds: int = 60) -> None:
        expires_at = time.monotonic() + max(1, ttl_seconds)
        async with self._lock:
            if len(self._store) >= self._max_entries and key not in self._store:
                oldest_key = min(self._store, key=lambda k: self._store[k][0])
                self._store.pop(oldest_key, None)
            self._store[key] = (expires_at, value)

    async def close(self) -> None:
        async with self._lock:
            self._store.clear()


class RedisResponseCache:
    """Lazy Redis cache adapter; falls back to None on Redis errors or missing package."""

    def __init__(self, redis_url: str) -> None:
        self._redis_url = redis_url
        self._client = None

    async def _ensure_client(self):
        if self._client is None:
            import redis.asyncio as aioredis  # type: ignore[import-not-found]

            self._client = aioredis.from_url(self._redis_url, decode_responses=True)
        return self._client

    async def get(self, key: str) -> str | None:
        try:
            client = await self._ensure_client()
            val = await client.get(key)
            return str(val) if val is not None else None
        except Exception:
            return None

    async def set(self, key: str, value: str, *, ttl_seconds: int = 60) -> None:
        try:
            client = await self._ensure_client()
            await client.set(key, value, ex=max(1, ttl_seconds))
        except Exception:
            return

    async def close(self) -> None:
        if self._client is not None:
            with contextlib.suppress(Exception):
                await self._client.aclose()
            self._client = None


def build_cache(redis_url: str = "") -> ResponseCache:
    if redis_url.strip():
        return RedisResponseCache(redis_url.strip())
    return InMemoryTTLCache()
