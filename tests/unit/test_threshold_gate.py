from __future__ import annotations

from pipeline.gates import ThresholdGate
from pipeline.types import GateDecision, Message, StageResult


def test_threshold_gate_passes_above_minimum() -> None:
    gate = ThresholdGate(field="score", minimum=0.8, loop_target="stage-a", max_attempts=3)
    result = gate.evaluate(StageResult.ok({"score": 0.9}), Message(run_id="run-1", payload={}))
    assert result.decision == GateDecision.PASS


def test_threshold_gate_loops_below_minimum() -> None:
    gate = ThresholdGate(field="score", minimum=0.8, loop_target="stage-a", max_attempts=3)
    result = gate.evaluate(
        StageResult.ok({"score": 0.5}),
        Message(run_id="run-1", payload={}, attempt=1),
    )
    assert result.decision == GateDecision.LOOP
    assert result.loop_target == "stage-a"


def test_threshold_gate_blocks_after_max_attempts() -> None:
    gate = ThresholdGate(field="score", minimum=0.8, loop_target="stage-a", max_attempts=2)
    result = gate.evaluate(
        StageResult.ok({"score": 0.5}),
        Message(run_id="run-1", payload={}, attempt=2),
    )
    assert result.decision == GateDecision.BLOCK