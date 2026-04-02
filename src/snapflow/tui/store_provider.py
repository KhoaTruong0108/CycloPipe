from __future__ import annotations

import os

from ..adapters.queues.sqlite import SQLiteQueueAdapter
from ..adapters.stores.sqlite import SQLiteStoreAdapter
from .providers.sqlite_stage_monitor import SQLiteStageMonitorProvider


def build_store_from_env() -> SQLiteStoreAdapter:
    db_path = os.getenv("SNAPFLOW_TUI_DB", "pipeline.db")
    return SQLiteStoreAdapter(db_path)


def build_queue_from_env() -> SQLiteQueueAdapter:
    db_path = os.getenv("SNAPFLOW_TUI_DB", "pipeline.db")
    return SQLiteQueueAdapter(db_path)


def build_stage_monitor_provider_from_env() -> SQLiteStageMonitorProvider:
    return SQLiteStageMonitorProvider(build_store_from_env())
