from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class MonitorFilter:
    stage_name: str
    state: Literal["in_process", "blocked"]
    search: str = ""
    limit: int = 200
    offset: int = 0
