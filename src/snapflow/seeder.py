from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from typing import Any, Callable, Generic, TypeVar

import orjson

from .runner.pipeline import PipelineRunner

T = TypeVar("T")


class PipelineSeeder(ABC, Generic[T]):
    def __init__(self, runner: PipelineRunner) -> None:
        self.runner = runner

    @abstractmethod
    def build_data(self, **kwargs: Any) -> T:
        ...

    async def seed(self, **kwargs: Any) -> str:
        data = self.build_data(**kwargs)
        return await self.runner.run(data)

    @classmethod
    def as_cli(cls, runner: PipelineRunner) -> Any:
        try:
            import typer
        except ImportError as exc:
            raise RuntimeError("typer is required to use PipelineSeeder.as_cli") from exc

        app = typer.Typer(help="Pipeline seeding commands")

        @app.command("seed")
        def seed(payload: str = typer.Option("{}", "--payload", help="JSON object passed as kwargs")) -> None:
            kwargs = orjson.loads(payload)
            if not isinstance(kwargs, dict):
                raise typer.BadParameter("--payload must decode into a JSON object")

            seeder = cls(runner)
            correlation_id = asyncio.run(seeder.seed(**kwargs))
            typer.echo(correlation_id)

        return app

    @classmethod
    def as_fastapi_dependency(cls, runner: PipelineRunner) -> Callable[..., Any]:
        seeder = cls(runner)

        async def dependency(**kwargs: Any) -> str:
            return await seeder.seed(**kwargs)

        return dependency
