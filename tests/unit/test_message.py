from __future__ import annotations

from pydantic import ValidationError

from pipeline.types import Message


def test_message_is_immutable() -> None:
    message = Message(run_id="run-1", payload={"value": 1})
    try:
        message.attempt = 2
    except ValidationError:
        pass
    else:
        raise AssertionError("Expected ValidationError when mutating Message")


def test_message_next_resets_attempt_and_preserves_trace() -> None:
    message = Message(run_id="run-1", payload={"value": 1}, attempt=4, origin="start")
    next_message = message.next({"value": 2}, origin="stage-a")

    assert next_message.attempt == 1
    assert next_message.payload == {"value": 2}
    assert next_message.origin == "stage-a"
    assert next_message.trace_id == message.trace_id


def test_message_looped_increments_attempt() -> None:
    message = Message(run_id="run-1", payload={"value": 1}, attempt=2)
    looped = message.looped({"value": 3}, origin="stage-b")

    assert looped.attempt == 3
    assert looped.payload == {"value": 3}
    assert looped.origin == "stage-b"