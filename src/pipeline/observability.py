from __future__ import annotations

from contextlib import contextmanager
from time import perf_counter
from typing import Iterator

import structlog
from opentelemetry import metrics, trace


def get_logger(name: str = "pipeline"):
    return structlog.get_logger(name)


def get_tracer(name: str = "pipeline"):
    return trace.get_tracer(name)


def get_meter(name: str = "pipeline"):
    return metrics.get_meter(name)


@contextmanager
def stage_span(name: str, **attributes: object) -> Iterator[object]:
    tracer = get_tracer()
    with tracer.start_as_current_span(name) as span:
        for key, value in attributes.items():
            span.set_attribute(key, value)
        yield span


@contextmanager
def timed_operation(name: str, **attributes: object) -> Iterator[dict[str, float]]:
    start = perf_counter()
    with stage_span(name, **attributes):
        payload: dict[str, float] = {}
        yield payload
    payload["duration_ms"] = (perf_counter() - start) * 1000.0