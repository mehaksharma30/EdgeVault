"""Best-effort Redis cache with explicit failure degradation and metrics."""

import os
from collections.abc import Awaitable, Callable

import redis.asyncio as redis


class EdgeCache:
    def __init__(self):
        self.client = redis.from_url(
            os.getenv("REDIS_URL", "redis://redis:6379/0"),
            decode_responses=True,
            socket_connect_timeout=0.5,
            socket_timeout=0.5,
        )
        self.hits = 0
        self.misses = 0
        self.errors = 0

    async def json(self, key: str, ttl_seconds: int, factory: Callable[[], Awaitable[str]]) -> str:
        try:
            cached = await self.client.get(key)
            if cached is not None:
                self.hits += 1
                return cached
            self.misses += 1
        except redis.RedisError:
            self.errors += 1
        value = await factory()
        try:
            await self.client.set(key, value, ex=ttl_seconds)
        except redis.RedisError:
            self.errors += 1
        return value

    async def invalidate(self, *keys: str) -> None:
        try:
            await self.client.delete(*keys)
        except redis.RedisError:
            self.errors += 1


cache = EdgeCache()
