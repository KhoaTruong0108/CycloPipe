from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from concurrent.futures import ProcessPoolExecutor
from typing import Any

from pipeline.types import GateResult, Message, RunRecord, RunStatus, StageResult


class Stage(ABC):
    name: str
    concurrency: int = 1

    @abstractmethod
    async def execute(self, message: Message) -> StageResult:
        ...


class SyncStage(Stage):
    _executor: ProcessPoolExecutor | None = None

    @abstractmethod
    def execute_sync(self, message: Message) -> StageResult:
        ...

    async def execute(self, message: Message) -> StageResult:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self.__class__._executor,
            self.execute_sync,
            message,
        )

    @classmethod
    def set_executor(cls, executor: ProcessPoolExecutor) -> None:
        cls._executor = executor


class Gate(ABC):
    @abstractmethod
    def evaluate(self, result: StageResult, message: Message) -> GateResult:
        ...


class StageStore(ABC):
    @abstractmethod
    async def save(
        self,
        run_id: str,
        stage_name: str,
        attempt: int,
        input_payload: Any,
        result: StageResult,
    ) -> None:
        ...

    @abstractmethod
    async def save_gate(
        self,
        run_id: str,
        stage_name: str,
        attempt: int,
        gate_result: GateResult,
    ) -> None:
        ...

    @abstractmethod
    async def load(
        self,
        run_id: str,
        stage_name: str,
        attempt: int | None = None,
    ) -> StageResult | None:
        ...

    @abstractmethod
    async def set_status(
        self,
        run_id: str,
        status: RunStatus,
        reason: str = "",
    ) -> None:
        ...

    @abstractmethod
    async def get_status(self, run_id: str) -> RunRecord | None:
        ...

    @abstractmethod
    async def list_runs(
        self,
        status: RunStatus | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[RunRecord]:
        ...


class PipelineQueue(ABC):
    @abstractmethod
    async def put(self, message: Message) -> None:
        ...

    @abstractmethod
    async def get(self) -> Message:
        ...

    @abstractmethod
    async def close(self) -> None:
        ...

    @property
    @abstractmethod
    def depth(self) -> int:
        ...