from __future__ import annotations

import asyncio
from dataclasses import dataclass
from time import monotonic
from uuid import uuid4

from ...interfaces.queue import QueueAdapter


@dataclass
class _QueueMessage:
    id: str
    correlation_id: str
    visible_at: float
    locked_until: float | None = None


class InMemoryQueueAdapter(QueueAdapter):
    def __init__(self) -> None:
        self._queues: dict[str, list[_QueueMessage]] = {}
        self._lock = asyncio.Lock()

    async def put(self, queue_name: str, correlation_id: str) -> None:
        async with self._lock:
            queue = self._queues.setdefault(queue_name, [])
            queue.append(
                _QueueMessage(
                    id=str(uuid4()),
                    correlation_id=correlation_id,
                    visible_at=monotonic(),
                )
            )

    async def claim(self, queue_name: str, visibility_timeout_ms: int = 30_000) -> tuple[str, str] | None:
        timeout_seconds = visibility_timeout_ms / 1000.0
        now = monotonic()

        async with self._lock:
            queue = self._queues.setdefault(queue_name, [])
            for message in queue:
                is_visible = message.visible_at <= now
                is_unlocked = message.locked_until is None or message.locked_until <= now
                if not (is_visible and is_unlocked):
                    continue

                message.locked_until = now + timeout_seconds
                return (message.correlation_id, message.id)

        return None

    async def ack(self, claim_id: str) -> None:
        async with self._lock:
            for queue in self._queues.values():
                for index, message in enumerate(queue):
                    if message.id == claim_id:
                        del queue[index]
                        return

    async def nack(self, claim_id: str) -> None:
        async with self._lock:
            now = monotonic()
            for queue in self._queues.values():
                for message in queue:
                    if message.id == claim_id:
                        message.locked_until = None
                        message.visible_at = now
                        return

    async def depth(self, queue_name: str) -> int:
        async with self._lock:
            queue = self._queues.get(queue_name, [])
            return len(queue)

    async def close(self) -> None:
        async with self._lock:
            self._queues.clear()
