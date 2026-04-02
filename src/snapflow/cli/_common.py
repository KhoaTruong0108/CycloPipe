from __future__ import annotations

import importlib
from typing import Any

from ..adapters.queues.sqlite import SQLiteQueueAdapter
from ..adapters.stores.sqlite import SQLiteStoreAdapter
from ..core.topology import Topology


def load_topology(spec: str) -> Topology:
    if ":" not in spec:
        raise ValueError("Topology spec must be formatted as 'module.submodule:object'")

    module_name, attr_name = spec.split(":", maxsplit=1)
    module = importlib.import_module(module_name)
    target = getattr(module, attr_name)

    candidate: Any = target() if callable(target) else target
    if not isinstance(candidate, Topology):
        raise TypeError("Topology spec must resolve to a Topology instance")
    return candidate


def sqlite_store(db_path: str) -> SQLiteStoreAdapter:
    return SQLiteStoreAdapter(db_path)


def sqlite_queue(db_path: str) -> SQLiteQueueAdapter:
    return SQLiteQueueAdapter(db_path)
