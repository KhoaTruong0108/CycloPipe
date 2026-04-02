from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class MonitorRow:
    id: str
    correlation_id: str
    stage_name: str
    status: str
    attempt: int
    artifact: str
    artifact_uri: str
    reason: str
    updated_at: str
    extra: dict[str, Any] = field(default_factory=dict)
