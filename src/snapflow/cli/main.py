from __future__ import annotations

import typer

from .dev_cmds import dev_app
from .doctor_cmds import doctor_app
from .dlq_cmds import dlq_app
from .queue_cmds import queue_app
from .runtime_cmds import runtime_app
from .run_cmds import runs_app


def build_cli(plugins: list[callable] | None = None) -> typer.Typer:
    app = typer.Typer(help="SnapFlow command-line interface")
    app.add_typer(queue_app, name="queue")
    app.add_typer(dlq_app, name="dlq")
    app.add_typer(runs_app, name="runs")
    app.add_typer(runtime_app, name="runtime")
    app.add_typer(doctor_app, name="doctor")
    app.add_typer(dev_app, name="dev")

    for plugin in plugins or []:
        plugin(app)

    return app


app = build_cli()


def main() -> None:
    app()


if __name__ == "__main__":
    main()
