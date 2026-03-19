from __future__ import annotations

from pipeline.interfaces import Gate
from pipeline.types import Message


class LoopingGate(Gate):
    max_attempts: int

    def _should_block_due_to_attempts(self, message: Message) -> bool:
        return message.attempt >= self.max_attempts