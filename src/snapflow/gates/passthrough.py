from __future__ import annotations

from typing import Any

from ..core.context import StateContext
from ..interfaces.gate import Gate


class PassthroughGate(Gate):
    def evaluate(self, ctx: StateContext[Any]) -> str | None:
        return None
