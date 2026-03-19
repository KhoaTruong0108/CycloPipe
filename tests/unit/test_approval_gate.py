from __future__ import annotations

from pipeline.gates import ApprovalGate
from pipeline.types import GateDecision, Message, StageResult


def test_approval_gate_loops_while_pending() -> None:
    gate = ApprovalGate(loop_target="review", max_attempts=3)
    result = gate.evaluate(StageResult.ok({"value": 1}), Message(run_id="run-1", payload={}))
    assert result.decision == GateDecision.LOOP
    assert result.loop_target == "review"


def test_approval_gate_passes_after_approval() -> None:
    gate = ApprovalGate(loop_target="review", max_attempts=3)
    gate.approve("run-1")
    result = gate.evaluate(StageResult.ok({"value": 1}), Message(run_id="run-1", payload={}))
    assert result.decision == GateDecision.PASS


def test_approval_gate_blocks_after_rejection() -> None:
    gate = ApprovalGate(loop_target="review", max_attempts=3)
    gate.reject("run-1")
    result = gate.evaluate(StageResult.ok({"value": 1}), Message(run_id="run-1", payload={}))
    assert result.decision == GateDecision.BLOCK