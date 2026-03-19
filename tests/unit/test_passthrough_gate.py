from __future__ import annotations

from pipeline.gates import PassthroughGate
from pipeline.types import GateDecision, Message, StageResult


def test_passthrough_gate_always_passes() -> None:
    gate = PassthroughGate()
    result = gate.evaluate(StageResult.ok({"value": 1}), Message(run_id="run-1", payload={}))
    assert result.decision == GateDecision.PASS