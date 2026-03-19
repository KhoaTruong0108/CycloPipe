from __future__ import annotations

from pipeline.interfaces import Gate
from pipeline.types import GateResult, Message, StageResult


class PassthroughGate(Gate):
    def evaluate(self, result: StageResult, message: Message) -> GateResult:
        return GateResult.passing()