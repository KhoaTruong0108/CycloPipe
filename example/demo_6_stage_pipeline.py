from __future__ import annotations

import argparse
import asyncio
import random
from pathlib import Path
from typing import Any

import orjson

try:
    from example.project_store_adapter import ProjectSQLiteStoreAdapter
except ModuleNotFoundError:
    # Support direct script execution: `python3 example/demo_6_stage_pipeline.py`
    from project_store_adapter import ProjectSQLiteStoreAdapter

from snapflow import (
    ArtifactRef,
    Executor,
    Gate,
    PipelineRunner,
    PipelineSeeder,
    RunStatus,
    SQLiteQueueAdapter,
    StageNode,
    StageResult,
    StateContext,
    Topology,
)


OUTPUT_ROOT = Path("example/demo_outputs")
DATABASE_DIRNAME = "database"
ARTIFACTS_DIRNAME = "artifacts"
LOGS_DIRNAME = "logs"
DB_FILENAME = "demo_6_stage.sqlite3"
SUMMARY_FILENAME = "summary.log"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the 6-stage SnapFlow demo")
    parser.add_argument(
        "--seed-count",
        type=int,
        default=5,
        help="Number of messages to seed in this run (default: 5)",
    )
    parser.add_argument(
        "--reset-db",
        action="store_true",
        help="Delete the existing demo DB before running",
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        default=OUTPUT_ROOT,
        help="Output root directory for database/artifacts/logs",
    )
    return parser.parse_args()


class ExploringSeeder(PipelineSeeder[dict[str, Any]]):
    def build_data(self, **kwargs: Any) -> dict[str, Any]:
        output_root = Path(kwargs.get("output_root", str(OUTPUT_ROOT))).resolve()
        layout = _prepare_output_layout(output_root)

        url = _random_url()
        slug = url.replace("https://", "").replace("/", "_")
        artifact_base = layout["artifacts"]

        return {
            "url": url,
            "attempts": 0,
            "score": 3,
            "txt_path": str((artifact_base / f"{slug}.txt").resolve()),
            "md_path": str((artifact_base / f"{slug}.md").resolve()),
            "summary_path": str((layout["logs"] / SUMMARY_FILENAME).resolve()),
            "dev_signature": "",
        }


class ScoringExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        _print_stage_context("scoring", ctx)
        await _random_stage_wait("scoring")
        attempts = int(ctx.data.get("attempts", 0)) + 1
        base_score = 3
        score = base_score * attempts

        return StageResult.ok(
            {
                **ctx.data,
                "attempts": attempts,
                "score": score,
            }
        )


class TailoringExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        _print_stage_context("tailoring", ctx)
        await _random_stage_wait("tailoring")
        score = int(ctx.data.get("score", 0))
        txt_path = Path(str(ctx.data["txt_path"]))
        txt_path.parent.mkdir(parents=True, exist_ok=True)

        if score < 8:
            random_line = _random_tailoring_line()
            with txt_path.open("a", encoding="utf-8") as handle:
                handle.write(random_line + "\n")
            _upsert_artifact_ref(ctx, txt_path, name="tailoring_output.txt", content_type="text/plain", stage_name="tailoring")

        return StageResult.ok(ctx.data)


class PackagingExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        _print_stage_context("packaging", ctx)
        await _random_stage_wait("packaging")
        txt_path = Path(str(ctx.data["txt_path"]))
        md_path = Path(str(ctx.data["md_path"]))
        md_path.parent.mkdir(parents=True, exist_ok=True)

        source = txt_path.read_text(encoding="utf-8") if txt_path.exists() else ""
        with md_path.open("w", encoding="utf-8") as handle:
            handle.write("# Packaged Artifact\n\n")
            handle.write(source)

        _upsert_artifact_ref(ctx, md_path, name="packaged_output.md", content_type="text/markdown", stage_name="packaging")

        return StageResult.ok(ctx.data)


class FailedStageExecutor(Executor[dict[str, Any]]):
    interaction_store: ProjectSQLiteStoreAdapter | None = None

    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        _print_stage_context("failed_stage", ctx)
        await _random_stage_wait("failed_stage")
        if self.interaction_store is None:
            raise RuntimeError("Interaction store is not configured.")

        status = await self.interaction_store.get_interaction_status(ctx.correlation_id)
        if status is None:
            raise RuntimeError("Missing user interaction status. Manual intervention required.")

        normalized = status.strip().lower()
        if not normalized:
            raise RuntimeError("User interaction status is empty. Manual intervention required.")

        # Requested behavior: allow pass when mapping exists, with fixed/approved as explicit statuses.
        allowed_by_mapping = True
        allowed_by_status = normalized in {"fixed", "approved"}
        if not (allowed_by_mapping or allowed_by_status):
            raise RuntimeError(f"User interaction status '{status}' is not allowed.")

        return StageResult.ok({**ctx.data, "interaction_status": status})


class SummaryExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        _print_stage_context("summary", ctx)
        await _random_stage_wait("summary")
        summary_path = Path(str(ctx.data["summary_path"]))
        summary_path.parent.mkdir(parents=True, exist_ok=True)

        entry = {
            "correlation_id": ctx.correlation_id,
            "current_stage": ctx.current_stage,
            "attempt": ctx.attempt,
            "url": ctx.data.get("url"),
            "score": ctx.data.get("score"),
            "attempts": ctx.data.get("attempts"),
            "txt_path": ctx.data.get("txt_path"),
            "md_path": ctx.data.get("md_path"),
            "dev_signature": ctx.data.get("dev_signature"),
        }
        with summary_path.open("a", encoding="utf-8") as handle:
            handle.write(orjson.dumps(entry).decode("utf-8") + "\n")

        return StageResult.ok(ctx.data)


class NextStageGate(Gate):
    def __init__(self, next_stage: str | None) -> None:
        self.next_stage = next_stage

    def evaluate(self, ctx: StateContext[Any]) -> str | None:
        _ = ctx
        return self.next_stage


class TailoringGate(Gate):
    def evaluate(self, ctx: StateContext[dict[str, Any]]) -> str | None:
        score = int(ctx.data.get("score", 0))
        if score < 8:
            return "scoring"
        return "packaging"


def build_topology(db_path: Path) -> Topology:
    queue = SQLiteQueueAdapter(str(db_path))
    store = ProjectSQLiteStoreAdapter(str(db_path))
    FailedStageExecutor.interaction_store = store

    return Topology(
        stages=[
            StageNode(id="scoring", executor=ScoringExecutor, gate=NextStageGate("tailoring")),
            StageNode(id="tailoring", executor=TailoringExecutor, gate=TailoringGate()),
            StageNode(id="packaging", executor=PackagingExecutor, gate=NextStageGate("failed_stage")),
            StageNode(id="failed_stage", executor=FailedStageExecutor, gate=NextStageGate("summary")),
            StageNode(id="summary", executor=SummaryExecutor, gate=NextStageGate(None)),
        ],
        edges=[
            ("scoring", "tailoring"),
            ("tailoring", "scoring"),
            ("tailoring", "packaging"),
            ("packaging", "failed_stage"),
            ("failed_stage", "summary"),
        ],
        default_dlq="global_dlq",
        queue_backend=queue,
        store_backend=store,
    )


def build_demo_topology() -> Topology:
    """No-arg topology factory used by `snapflow dev worker --topology ...` commands."""
    layout = _prepare_output_layout(OUTPUT_ROOT)
    return build_topology(layout["database"] / DB_FILENAME)


async def wait_for_terminal_status(topology: Topology, correlation_id: str, timeout: float = 10.0) -> RunStatus:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        run = await topology.store_backend.get_run(correlation_id)
        if run is not None and run.status in {RunStatus.COMPLETED, RunStatus.BLOCKED, RunStatus.ERROR}:
            return run.status
        await asyncio.sleep(0.05)
    raise TimeoutError(f"Run {correlation_id} did not reach terminal status in {timeout} seconds")


async def apply_dev_signature_and_redrive(topology: Topology, signature: str) -> int:
    if not isinstance(topology.store_backend, ProjectSQLiteStoreAdapter):
        raise TypeError("Demo requires ProjectSQLiteStoreAdapter for user interaction status redrive")

    entries = await topology.store_backend.list_dlq("global_dlq", limit=500, offset=0)
    redriven = 0

    for entry in entries:
        if entry.redriven_at is not None:
            continue

        ctx = await topology.store_backend.load_context(entry.correlation_id)
        if ctx is None:
            continue

        await topology.store_backend.upsert_interaction_status(
            correlation_id=entry.correlation_id,
            status="approved",
            note=f"{signature} manual redrive",
        )

        updated_ctx = ctx.model_copy(update={"data": {**ctx.data, "dev_signature": signature}})
        await topology.store_backend.save_context(updated_ctx)
        await topology.queue_backend.put(entry.stage_name, entry.correlation_id)
        await topology.store_backend.mark_redriven(entry.id)
        await topology.store_backend.set_run_status(entry.correlation_id, RunStatus.RUNNING, reason="")
        redriven += 1

    return redriven


async def main(seed_count: int, reset_db: bool, output_root: Path) -> None:
    layout = _prepare_output_layout(output_root)
    db_path = layout["database"] / DB_FILENAME
    if reset_db and db_path.exists():
        db_path.unlink()

    topology = build_topology(db_path)
    runner = PipelineRunner(topology)
    seeder = ExploringSeeder(runner)

    try:
        await runner.start()

        print("Output layout:")
        print("  DB file:", db_path.resolve())
        print("  Artifacts:", layout["artifacts"].resolve())
        print("  Logs:", layout["logs"].resolve())

        print(f"Seeding {seed_count} random URL messages...")
        correlation_ids: list[str] = []
        for _ in range(seed_count):
            correlation_id = await seeder.seed(output_root=str(output_root))
            correlation_ids.append(correlation_id)
            print("  seeded:", correlation_id)

        # print("Waiting for runs to block at failed_stage...")
        # for correlation_id in correlation_ids:
        #     status = await wait_for_terminal_status(topology, correlation_id)
        #     print("  status before redrive:", correlation_id, status.value)

        # redriven = await apply_dev_signature_and_redrive(topology, signature="dev-approved-2026-04-01")
        # print("Redriven entries:", redriven)

        # print("Waiting for runs to complete after redrive...")
        # for correlation_id in correlation_ids:
        #     status = await wait_for_terminal_status(topology, correlation_id)
        #     print("  status after redrive:", correlation_id, status.value)

        # print("Done. Summary log written to", (layout["logs"] / SUMMARY_FILENAME).resolve())
    finally:
        await runner.shutdown(mode="drain")


def _random_url() -> str:
    hosts = [
        "https://example.com",
        "https://news.ycombinator.com",
        "https://docs.python.org",
        "https://pydantic.dev",
        "https://github.com",
    ]
    suffix = "".join(random.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(10))
    return f"{random.choice(hosts)}/r/{suffix}"


def _random_tailoring_line() -> str:
    chunks = [
        "context-augment",
        "tokenize-step",
        "prompt-variant",
        "quality-pass",
        "artifact-append",
        "loop-refine",
    ]
    return " ".join(random.sample(chunks, k=3))


async def _random_stage_wait(stage_name: str) -> None:
    delay = random.randint(1, 4)
    print(f"[{stage_name}] wait {delay}s")
    await asyncio.sleep(delay)


def _print_stage_context(stage_name: str, ctx: StateContext[dict[str, Any]]) -> None:
    snapshot = {
        "correlation_id": ctx.correlation_id,
        "trace_id": ctx.trace_id,
        "current_stage": ctx.current_stage,
        "attempt": ctx.attempt,
        "data": ctx.data,
    }
    print(f"[{stage_name}] context={orjson.dumps(snapshot).decode('utf-8')}")


def _upsert_artifact_ref(
    ctx: StateContext[dict[str, Any]],
    path: Path,
    name: str,
    content_type: str,
    stage_name: str,
) -> None:
    if not path.exists():
        return

    ref = ArtifactRef(
        uri=str(path.resolve()),
        name=name,
        content_type=content_type,
        size_bytes=path.stat().st_size,
        stage_name=stage_name,
    )

    # Keep latest artifact metadata for same URI to avoid duplicate rows across loops.
    existing = [item for item in ctx.artifact_refs if item.uri != ref.uri]
    existing.append(ref)
    ctx.artifact_refs = existing


def _prepare_output_layout(output_root: Path) -> dict[str, Path]:
    root = output_root.resolve()
    database = root / DATABASE_DIRNAME
    artifacts = root / ARTIFACTS_DIRNAME
    logs = root / LOGS_DIRNAME

    database.mkdir(parents=True, exist_ok=True)
    artifacts.mkdir(parents=True, exist_ok=True)
    logs.mkdir(parents=True, exist_ok=True)

    return {
        "root": root,
        "database": database,
        "artifacts": artifacts,
        "logs": logs,
    }


if __name__ == "__main__":
    args = parse_args()
    asyncio.run(main(seed_count=args.seed_count, reset_db=args.reset_db, output_root=args.output_root))
