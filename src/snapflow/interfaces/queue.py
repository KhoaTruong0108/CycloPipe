from __future__ import annotations

from abc import ABC, abstractmethod


class QueueAdapter(ABC):
    @abstractmethod
    async def put(self, queue_name: str, correlation_id: str) -> None:
        ...

    @abstractmethod
    async def claim(self, queue_name: str, visibility_timeout_ms: int = 30_000) -> tuple[str, str] | None:
        ...

    @abstractmethod
    async def ack(self, claim_id: str) -> None:
        ...

    @abstractmethod
    async def nack(self, claim_id: str) -> None:
        ...

    @abstractmethod
    async def depth(self, queue_name: str) -> int:
        ...

    @abstractmethod
    async def close(self) -> None:
        ...
