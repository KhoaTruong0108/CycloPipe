from __future__ import annotations

import asyncio

from pipeline.interfaces import PipelineQueue
from pipeline.types import Message


class MemoryQueue(PipelineQueue):
    def __init__(self, maxsize: int = 0) -> None:
        self._queue: asyncio.Queue[Message] = asyncio.Queue(maxsize=maxsize)
        self._closed = False

    async def put(self, message: Message) -> None:
        if self._closed:
            raise RuntimeError("Queue is closed")
        await self._queue.put(message)

    async def get(self) -> Message:
        return await self._queue.get()

    async def close(self) -> None:
        self._closed = True

    @property
    def depth(self) -> int:
        return self._queue.qsize()