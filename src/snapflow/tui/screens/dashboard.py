from __future__ import annotations

from datetime import datetime, timezone

from ...core.records import RunStatus
from ..store_provider import build_store_from_env


def dashboard_content():
    try:
        from textual.widgets import Static
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    class DashboardWidget(Static):
        def __init__(self) -> None:
            super().__init__("Loading dashboard metrics...")
            self._store = build_store_from_env()

        async def on_mount(self) -> None:
            self.set_interval(2.0, self._schedule_refresh)
            self._schedule_refresh()

        def _schedule_refresh(self) -> None:
            self.run_worker(self._refresh(), exclusive=True)

        async def _refresh(self) -> None:
            try:
                runs = await self._store.list_runs(status=None, limit=1000, offset=0)
                total = len(runs)
                running = sum(1 for run in runs if run.status == RunStatus.RUNNING)
                completed = sum(1 for run in runs if run.status == RunStatus.COMPLETED)
                blocked = sum(1 for run in runs if run.status == RunStatus.BLOCKED)
                errored = sum(1 for run in runs if run.status == RunStatus.ERROR)
                completion_rate = (completed / total * 100.0) if total > 0 else 0.0

                await self._store._ensure_initialized()  # noqa: SLF001
                aiosqlite = self._store._import_aiosqlite()  # noqa: SLF001

                async with aiosqlite.connect(self._store._db_path) as conn:  # noqa: SLF001
                    cursor = await conn.execute(
                        """
                        SELECT queue_name, correlation_id, created_at, delivery_count, locked_until
                        FROM queue_messages
                        ORDER BY created_at DESC
                        LIMIT 10
                        """
                    )
                    recent_messages = await cursor.fetchall()

                refreshed_at = datetime.now(timezone.utc).strftime("%H:%M:%S")

                queue_lines = [
                    "",
                    "Queue Messages (10 most recent)",
                ]
                if not recent_messages:
                    queue_lines.append("No queued messages")
                else:
                    queue_lines.append("queue_name | correlation_id | delivery_count | created_at | locked")
                    for queue_name, correlation_id, created_at, delivery_count, locked_until in recent_messages:
                        locked = "yes" if locked_until is not None else "no"
                        queue_lines.append(
                            f"{queue_name} | {correlation_id} | {delivery_count} | {created_at:.3f} | {locked}"
                        )

                self.update(
                    "\n".join(
                        [
                            "Dashboard",
                            f"Last refresh (UTC): {refreshed_at}",
                            f"Total runs: {total}",
                            f"Running: {running}",
                            f"Completed: {completed}",
                            f"Blocked: {blocked}",
                            f"Error: {errored}",
                            f"Completion rate: {completion_rate:.1f}%",
                            *queue_lines,
                        ]
                    )
                )
            except Exception as exc:
                self.update(f"Dashboard error: {exc}")

    return DashboardWidget()
