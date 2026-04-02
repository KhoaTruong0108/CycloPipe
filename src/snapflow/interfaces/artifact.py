from __future__ import annotations

from abc import ABC, abstractmethod

from ..core.context import ArtifactRef


class ArtifactRegistry(ABC):
    @abstractmethod
    async def save(
        self,
        data: bytes,
        name: str,
        content_type: str,
        correlation_id: str,
        stage_name: str,
    ) -> ArtifactRef:
        ...

    @abstractmethod
    async def load(self, uri: str) -> bytes:
        ...

    @abstractmethod
    async def delete(self, uri: str) -> None:
        ...
