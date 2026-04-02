from __future__ import annotations

import os

from ..adapters.stores.sqlite import SQLiteStoreAdapter


def build_store_from_env() -> SQLiteStoreAdapter:
    db_path = os.getenv("SNAPFLOW_TUI_DB", "pipeline.db")
    return SQLiteStoreAdapter(db_path)
