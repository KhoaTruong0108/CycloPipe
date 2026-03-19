from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from pipeline.interfaces import StageStore
from pipeline.types import GateResult, RunRecord, RunStatus, StageResult


class InMemoryStore(StageStore):
    def __init__(self) -> None:
        self._stage_records: dict[tuple[str, str, int], tuple[Any, StageResult]] = {}
        self._gate_records: dict[tuple[str, str, int], GateResult] = {}
        self._runs: dict[str, RunRecord] = {}

    def _now(self) -> datetime:
        return datetime.now(timezone.utc)

    def _stage_count(self, run_id: str) -> int:
        return sum(1 for key in self._stage_records if key[0] == run_id)

    def _ensure_run(self, run_id: str) -> None:
        if run_id in self._runs:
            return
        now = self._now()
        self._runs[run_id] = RunRecord(
            run_id=run_id,
            status=RunStatus.RUNNING,
            reason="",
            started_at=now,
            updated_at=now,
            stage_count=0,
        )

    async def save(
        self,
        run_id: str,
        stage_name: str,
        attempt: int,
        input_payload: Any,
        result: StageResult,
    ) -> None:
        self._ensure_run(run_id)
        key = (run_id, stage_name, attempt)
        if key in self._stage_records:
            return
        self._stage_records[key] = (input_payload, result)
        record = self._runs[run_id]
        self._runs[run_id] = record.model_copy(
            update={"updated_at": self._now(), "stage_count": self._stage_count(run_id)}
        )

    async def save_gate(
        self,
        run_id: str,
        stage_name: str,
        attempt: int,
        gate_result: GateResult,
    ) -> None:
        self._ensure_run(run_id)
        key = (run_id, stage_name, attempt)
        if key in self._gate_records:
            return
        self._gate_records[key] = gate_result
        record = self._runs[run_id]
        self._runs[run_id] = record.model_copy(update={"updated_at": self._now()})

    async def load(
        self,
        run_id: str,
        stage_name: str,
        attempt: int | None = None,
    ) -> StageResult | None:
        if attempt is not None:
            record = self._stage_records.get((run_id, stage_name, attempt))
            return None if record is None else record[1]
        matching = [
            (key_attempt, value)
            for (key_run, key_stage, key_attempt), value in self._stage_records.items()
            if key_run == run_id and key_stage == stage_name
        ]
        if not matching:
            return None
        latest_attempt = max(matching, key=lambda item: item[0])
        return latest_attempt[1][1]

    async def set_status(
        self,
        run_id: str,
        status: RunStatus,
        reason: str = "",
    ) -> None:
        self._ensure_run(run_id)
        current = self._runs[run_id]
        self._runs[run_id] = current.model_copy(
            update={
                "status": status,
                "reason": reason,
                "updated_at": self._now(),
                "stage_count": self._stage_count(run_id),
            }
        )

    async def get_status(self, run_id: str) -> RunRecord | None:
        return self._runs.get(run_id)

    async def list_runs(
        self,
        status: RunStatus | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[RunRecord]:
        runs = list(self._runs.values())
        if status is not None:
            runs = [run for run in runs if run.status == status]
        runs.sort(key=lambda run: run.updated_at, reverse=True)
        return runs[offset : offset + limit]