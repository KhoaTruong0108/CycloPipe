# SnapFlow

SnapFlow is an async, stage-based pipeline framework with pluggable queue/store adapters, DLQ support, and a CLI/TUI for operations.

## Install

Install from a local path:

```bash
python -m pip install /absolute/path/to/SnapFlow
```

Install with optional extras:

```bash
python -m pip install /absolute/path/to/SnapFlow[all]
```

Install from Git:

```bash
python -m pip install "git+https://github.com/<org>/<repo>.git"
```

## Quick import check

```python
from snapflow import PipelineRunner, Topology, StageNode, StageResult
```

## CLI

After install, the `snapflow` command is available:

```bash
snapflow --help
```

## Development setup

```bash
python -m pip install -e .[dev]
python -m pytest -q
```

## Demos

```bash
python example/demo_pipeline.py
python example/demo_persistent_pipeline.py
python example/demo_6_stage_pipeline.py --seed-count 5
python example/demo_whole_flow.py
python example/demo_whole_flow.py --tui
```
