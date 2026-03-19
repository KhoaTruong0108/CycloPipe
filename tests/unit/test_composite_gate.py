from __future__ import annotations

from pipeline.gates import CompositeGate, PassthroughGate, ThresholdGate
from pipeline.types import GateDecision, Message, StageResult


def test_composite_gate_returns_first_non_pass() -> None:
    gate = CompositeGate(
        [
            PassthroughGate(),
            ThresholdGate(field="score", minimum=0.8, loop_target="stage-a", max_attempts=3),
            PassthroughGate(),
        ]
    )
    result = gate.evaluate(
        StageResult.ok({"score": 0.3}),
        Message(run_id="run-1", payload={}),
    )
    assert result.decision == GateDecision.LOOP


def test_composite_gate_passes_when_all_pass() -> None:
    gate = CompositeGate([PassthroughGate(), PassthroughGate()])
    result = gate.evaluate(StageResult.ok({"score": 1.0}), Message(run_id="run-1", payload={}))
    assert result.decision == GateDecision.PASS