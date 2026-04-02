from __future__ import annotations

import asyncio

from ..interfaces.queue import QueueAdapter


class MessagePoller:
    def __init__(
        self,
        queue: QueueAdapter,
        queue_name: str,
        visibility_timeout_ms: int,
        poll_interval_ms: int,
    ) -> None:
        self._queue = queue
        self._queue_name = queue_name
        self._visibility_timeout_ms = visibility_timeout_ms
        self._poll_interval_seconds = poll_interval_ms / 1000.0

    async def claim_next(self) -> tuple[str, str] | None:
        while True:
            claimed = await self._queue.claim(
                self._queue_name,
                visibility_timeout_ms=self._visibility_timeout_ms,
            )
            if claimed is not None:
                return claimed
            await asyncio.sleep(self._poll_interval_seconds)

    async def ack(self, claim_id: str) -> None:
        await self._queue.ack(claim_id)

    async def nack(self, claim_id: str) -> None:
        await self._queue.nack(claim_id)
