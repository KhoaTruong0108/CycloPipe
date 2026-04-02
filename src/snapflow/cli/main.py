from __future__ import annotations

import typer

from .dev_cmds import dev_app
from .dlq_cmds import dlq_app
from .queue_cmds import queue_app
from .run_cmds import runs_app

app = typer.Typer(help="SnapFlow command-line interface")
app.add_typer(queue_app, name="queue")
app.add_typer(dlq_app, name="dlq")
app.add_typer(runs_app, name="runs")
app.add_typer(dev_app, name="dev")


def main() -> None:
    app()


if __name__ == "__main__":
    main()
