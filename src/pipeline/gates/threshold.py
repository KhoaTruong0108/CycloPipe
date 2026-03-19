from __future__ import annotations

from pipeline.gates.base import LoopingGate
from pipeline.types import GateResult, Message, StageResult


class ThresholdGate(LoopingGate):
    def __init__(
        self,
        field: str,
        minimum: float,
        loop_target: str,
        max_attempts: int,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self.field = field
        self.minimum = minimum
        self.loop_target = loop_target
        self.max_attempts = max_attempts

    def evaluate(self, result: StageResult, message: Message) -> GateResult:
        try:
            score = float(result.output[self.field])
        except (KeyError, TypeError, ValueError) as exc:
            return GateResult.blocking(
                reason=f"ThresholdGate: cannot read field '{self.field}': {exc}"
            )

        if score >= self.minimum:
            return GateResult.passing()

        if self._should_block_due_to_attempts(message):
            return GateResult.blocking(
                reason=(
                    f"ThresholdGate: field '{self.field}' = {score:.4f} never reached "
                    f"{self.minimum} after {message.attempt} attempt(s)"
                )
            )

        return GateResult.looping(
            target=self.loop_target,
            reason=(
                f"ThresholdGate: {self.field}={score:.4f} < {self.minimum}, "
                f"attempt {message.attempt}"
            ),
        )