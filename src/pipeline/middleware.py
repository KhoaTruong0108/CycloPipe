from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from pipeline.observability import get_logger


class RetryMiddleware:
    def __init__(self, retries: int = 3, base_delay_seconds: float = 0.1) -> None:
        self.retries = retries
        self.base_delay_seconds = base_delay_seconds

    async def __call__(
        self,
        func: Callable[..., Awaitable[Any]],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        attempt = 0
        while True:
            try:
                return await func(*args, **kwargs)
            except Exception:
                attempt += 1
                if attempt > self.retries:
                    raise
                await asyncio.sleep(self.base_delay_seconds * (2 ** (attempt - 1)))


class LoggingMiddleware:
    def __init__(self, logger_name: str = "pipeline") -> None:
        self.logger = get_logger(logger_name)

    async def __call__(
        self,
        func: Callable[..., Awaitable[Any]],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        self.logger.info("middleware.call", function=getattr(func, "__name__", repr(func)))
        return await func(*args, **kwargs)