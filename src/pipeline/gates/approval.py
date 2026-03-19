from __future__ import annotations

from datetime import datetime, timezone
from threading import Lock

from pipeline.gates.base import LoopingGate
from pipeline.types import GateResult, Message, StageResult


class ApprovalGate(LoopingGate):
    def __init__(
        self,
        loop_target: str,
        max_attempts: int = 100,
        ttl_seconds: float | None = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self.loop_target = loop_target
        self.max_attempts = max_attempts
        self.ttl_seconds = ttl_seconds
        self._decisions: dict[str, bool] = {}
        self._submitted_at: dict[str, datetime] = {}
        self._lock = Lock()

    def approve(self, run_id: str) -> None:
        with self._lock:
            self._decisions[run_id] = True

    def reject(self, run_id: str) -> None:
        with self._lock:
            self._decisions[run_id] = False

    def evaluate(self, result: StageResult, message: Message) -> GateResult:
        run_id = message.run_id
        now = datetime.now(timezone.utc)

        with self._lock:
            if run_id not in self._submitted_at:
                self._submitted_at[run_id] = now

            if self.ttl_seconds is not None:
                age = (now - self._submitted_at[run_id]).total_seconds()
                if age > self.ttl_seconds:
                    self._decisions.pop(run_id, None)
                    self._submitted_at.pop(run_id, None)
                    return GateResult.blocking(
                        reason=f"ApprovalGate: TTL of {self.ttl_seconds}s exceeded"
                    )

            decision = self._decisions.pop(run_id, None)
            if decision is True:
                self._submitted_at.pop(run_id, None)
                return GateResult.passing()
            if decision is False:
                self._submitted_at.pop(run_id, None)
                return GateResult.blocking(reason="ApprovalGate: manually rejected")

        if self._should_block_due_to_attempts(message):
            return GateResult.blocking(
                reason=f"ApprovalGate: no decision after {message.attempt} poll cycles"
            )

        return GateResult.looping(
            target=self.loop_target,
            reason=f"ApprovalGate: awaiting decision (attempt {message.attempt})",
        )