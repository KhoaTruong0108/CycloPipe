from __future__ import annotations

from datetime import datetime, timezone

from ...core.records import RunStatus
from ..store_provider import build_store_from_env


def queue_depths_content():
    try:
        from textual.widgets import Static
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    class QueueDepthsWidget(Static):
        def __init__(self) -> None:
            super().__init__("Loading queue depth estimates...")
            self._store = build_store_from_env()

        async def on_mount(self) -> None:
            self.set_interval(2.0, self._schedule_refresh)
            self._schedule_refresh()

        def _schedule_refresh(self) -> None:
            self.run_worker(self._refresh(), exclusive=True)

        async def _refresh(self) -> None:
            try:
                runs = await self._store.list_runs(status=RunStatus.RUNNING, limit=1000, offset=0)
                per_stage: dict[str, int] = {}

                for run in runs:
                    ctx = await self._store.load_context(run.correlation_id)
                    if ctx is None:
                        continue
                    per_stage[ctx.current_stage] = per_stage.get(ctx.current_stage, 0) + 1

                refreshed_at = datetime.now(timezone.utc).strftime("%H:%M:%S")
                if not per_stage:
                    self.update(
                        "\n".join(
                            [
                                "Queue Depths (from running context current_stage)",
                                f"Last refresh (UTC): {refreshed_at}",
                                "No running contexts",
                            ]
                        )
                    )
                    return

                lines = ["Queue Depths (from running context current_stage)", f"Last refresh (UTC): {refreshed_at}"]
                for stage_name in sorted(per_stage):
                    lines.append(f"{stage_name}: {per_stage[stage_name]}")
                self.update("\n".join(lines))
            except Exception as exc:
                self.update(f"Queue depths error: {exc}")

    return QueueDepthsWidget()
