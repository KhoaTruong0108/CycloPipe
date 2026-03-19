from __future__ import annotations

from typing import Any

import orjson
from redis.asyncio import Redis

from pipeline.interfaces import PipelineQueue
from pipeline.types import Message


class RedisStreamQueue(PipelineQueue):
    def __init__(
        self,
        stream_name: str,
        redis: Redis | None = None,
        url: str = "redis://localhost:6379/0",
        block_ms: int = 1000,
    ) -> None:
        self._stream_name = stream_name
        self._redis = redis or Redis.from_url(url)
        self._block_ms = block_ms
        self._last_id = "0-0"
        self._closed = False

    async def put(self, message: Message) -> None:
        if self._closed:
            raise RuntimeError("Queue is closed")
        payload = orjson.dumps(message.model_dump(mode="json"))
        await self._redis.xadd(self._stream_name, {"payload": payload})

    async def get(self) -> Message:
        while True:
            if self._closed:
                raise RuntimeError("Queue is closed")
            response = await self._redis.xread(
                {self._stream_name: self._last_id},
                block=self._block_ms,
                count=1,
            )
            if not response:
                continue
            _, entries = response[0]
            entry_id, data = entries[0]
            self._last_id = entry_id.decode() if isinstance(entry_id, bytes) else str(entry_id)
            raw = data.get("payload")
            if isinstance(raw, memoryview):
                raw = raw.tobytes()
            if isinstance(raw, bytes):
                parsed = orjson.loads(raw)
            elif isinstance(raw, str):
                parsed = orjson.loads(raw.encode())
            else:
                raise RuntimeError("Redis stream payload is missing")
            return Message.model_validate(parsed)

    async def close(self) -> None:
        self._closed = True
        await self._redis.aclose()

    @property
    def depth(self) -> int:
        return 0