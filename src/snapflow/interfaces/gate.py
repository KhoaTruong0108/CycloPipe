from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from ..core.context import StateContext


class Gate(ABC):
    @abstractmethod
    def evaluate(self, ctx: StateContext[Any]) -> str | None:
        """Return next stage id, None for completion, or raise BlockedError."""
