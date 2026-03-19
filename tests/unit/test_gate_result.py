from __future__ import annotations

import pytest

from pipeline.types import GateDecision, GateResult


def test_gate_result_loop_requires_target() -> None:
    with pytest.raises(ValueError):
        GateResult(decision=GateDecision.LOOP)


def test_gate_result_helpers() -> None:
    assert GateResult.passing().decision == GateDecision.PASS
    assert GateResult.blocking("nope").reason == "nope"
    loop = GateResult.looping("stage-a", "retry")
    assert loop.loop_target == "stage-a"
    assert loop.reason == "retry"