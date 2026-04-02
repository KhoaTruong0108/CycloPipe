from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Generic, TypeVar

from ..core.context import StateContext
from ..core.result import StageResult

T = TypeVar("T")


class Executor(ABC, Generic[T]):
    @abstractmethod
    async def execute(self, ctx: StateContext[T]) -> StageResult[T]:
        """Run stage business logic and return a StageResult."""
