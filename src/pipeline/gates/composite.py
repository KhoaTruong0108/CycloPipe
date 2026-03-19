from __future__ import annotations

from pipeline.interfaces import Gate
from pipeline.types import GateDecision, GateResult, Message, StageResult


class CompositeGate(Gate):
    def __init__(self, gates: list[Gate]) -> None:
        if not gates:
            raise ValueError("CompositeGate requires at least one gate")
        self.gates = gates

    def evaluate(self, result: StageResult, message: Message) -> GateResult:
        for gate in self.gates:
            gate_result = gate.evaluate(result, message)
            if gate_result.decision != GateDecision.PASS:
                return gate_result
        return GateResult.passing()