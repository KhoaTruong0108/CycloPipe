# SnapFlow

This directory contains a reusable async pipeline framework under `src/pipeline/`.

## What this package provides

- Immutable message and result types
- Ordered async stage execution with per-stage queues
- Optional gate checks between stages
- Loop support for iterative retry/approval flows
- Pluggable stores for run state and stage records
- In-memory, SQLite, and PostgreSQL store implementations

## Quick start

### Use from another project

Install from a local path:

```bash
python -m pip install /absolute/path/to/SnapFlow
```

Or install from Git:

```bash
python -m pip install "git+https://github.com/<org>/<repo>.git"
```

Then import from either namespace:

```python
from snapflow import AsyncPipelineRunner, InMemoryStore
# or
from pipeline import AsyncPipelineRunner, InMemoryStore
```

### 1) Install dependencies

From this folder:

```bash
python -m pip install -e .[full]
```

### 2) Run tests

```bash
python -m pytest -q
```

### 3) Run the end-to-end demo

```bash
python example/demo_pipeline.py
```

### 4) Run the persistent demo (SQLite)

```bash
python example/demo_persistent_pipeline.py
```

This creates `pipeline_demo.sqlite3` and then re-opens a fresh `SqliteStore`
to show that run status and stage records are persisted to disk.

Optional Redis queue mode for the persistent demo:

```bash
PIPELINE_DEMO_REDIS=1 PIPELINE_DEMO_REDIS_URL=redis://localhost:6379/0 python example/demo_persistent_pipeline.py
```

The demo shows:

- A three-stage pipeline
- A threshold gate that loops one stage until confidence reaches a minimum
- Final run status and per-stage persisted outputs

## Core concepts

### Stage

A stage is a unit of async work that receives a `Message` and returns a `StageResult`.

The stage interfaces and ready-to-use implementations are here:

- `pipeline/interfaces.py`: `Stage` and `SyncStage` contracts
- `pipeline/stages.py`: `AsyncFunctionStage` and `SyncFunctionStage`

Example using built-in function stages:

```python
from pipeline import AsyncFunctionStage, Message, StageResult


async def ingest_fn(message: Message) -> StageResult:
    return StageResult.ok({"value": message.payload["value"] + 1})


ingest = AsyncFunctionStage("ingest", ingest_fn)
```

### Gate

A gate evaluates stage output and decides one of:

- Pass: continue to the next stage
- Loop: send output to another stage (often itself)
- Block: stop the run

### Store

A store persists stage outputs, gate decisions, and run-level status.

## Minimal usage pattern

```python
store = InMemoryStore()
runner = AsyncPipelineRunner(
    stages=[...],
    store=store,
    gates={...},
)

record = await runner.run_until_complete(payload={...}, timeout=5)
```

## Files to inspect first

- `pipeline/runner.py`: orchestration and retry behavior
- `pipeline/types.py`: immutable domain objects
- `pipeline/interfaces.py`: stage/gate/store/queue contracts
- `pipeline/stages.py`: concrete stage implementations
- `demo_pipeline.py`: runnable end-to-end example
