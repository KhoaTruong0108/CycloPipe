from __future__ import annotations

from typing import Any, Protocol

from ..models.monitor_filter import MonitorFilter
from ..models.monitor_row import MonitorRow


class StageMonitorProvider(Protocol):
    async def list_stage_names(self) -> list[str]: ...

    async def list_rows(self, f: MonitorFilter) -> list[MonitorRow]: ...

    async def get_details(self, row_id: str) -> dict[str, Any] | None: ...

    async def list_actions(self, row_id: str) -> list[str]: ...

    async def invoke_action(self, row_id: str, action: str, payload: dict[str, Any] | None = None) -> None: ...
