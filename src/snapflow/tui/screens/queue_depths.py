from __future__ import annotations

from datetime import datetime, timezone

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
                await self._store._ensure_initialized()  # noqa: SLF001
                aiosqlite = self._store._import_aiosqlite()  # noqa: SLF001

                async with aiosqlite.connect(self._store._db_path) as conn:  # noqa: SLF001
                    cursor = await conn.execute(
                        """
                        SELECT queue_name, correlation_id, created_at, delivery_count, locked_until
                        FROM queue_messages
                        ORDER BY created_at DESC
                        """
                    )
                    recent_messages = await cursor.fetchall()

                refreshed_at = datetime.now(timezone.utc).strftime("%H:%M:%S")
                if not recent_messages:
                    self.update(
                        "\n".join(
                            [
                                "Queue Messages (10 most recent)",
                                f"Last refresh (UTC): {refreshed_at}",
                                "No queued messages",
                            ]
                        )
                    )
                    return

                lines = [
                    "Queue Messages (10 most recent)",
                    f"Last refresh (UTC): {refreshed_at}",
                    "queue_name | correlation_id | delivery_count | created_at | locked",
                ]
                for queue_name, correlation_id, created_at, delivery_count, locked_until in recent_messages:
                    locked = "yes" if locked_until is not None else "no"
                    lines.append(
                        f"{queue_name} | {correlation_id} | {delivery_count} | {created_at:.3f} | {locked}"
                    )
                self.update("\n".join(lines))
            except Exception as exc:
                self.update(f"Queue depths error: {exc}")

    return QueueDepthsWidget()
