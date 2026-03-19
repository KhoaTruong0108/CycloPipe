from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from pipeline.interfaces import Stage, SyncStage
from pipeline.types import Message, StageResult


class AsyncFunctionStage(Stage):
    def __init__(
        self,
        name: str,
        func: Callable[[Message], Awaitable[StageResult]],
        *,
        concurrency: int = 1,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        self.name = name
        self._func = func
        self.concurrency = concurrency

    async def execute(self, message: Message) -> StageResult:
        return await self._func(message)


class SyncFunctionStage(SyncStage):
    def __init__(
        self,
        name: str,
        func: Callable[[Message], StageResult],
        *,
        concurrency: int = 1,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        self.name = name
        self._func = func
        self.concurrency = concurrency

    def execute_sync(self, message: Message) -> StageResult:
        return self._func(message)
