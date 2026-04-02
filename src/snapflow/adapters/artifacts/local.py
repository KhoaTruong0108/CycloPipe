from __future__ import annotations

import asyncio
from pathlib import Path

from ...core.context import ArtifactRef
from ...interfaces.artifact import ArtifactRegistry


class LocalArtifactRegistry(ArtifactRegistry):
    def __init__(self, base_dir: str) -> None:
        self._base_dir = Path(base_dir)
        self._base_dir.mkdir(parents=True, exist_ok=True)

    async def save(
        self,
        data: bytes,
        name: str,
        content_type: str,
        correlation_id: str,
        stage_name: str,
    ) -> ArtifactRef:
        target_dir = self._base_dir / correlation_id / stage_name
        target_dir.mkdir(parents=True, exist_ok=True)
        target_path = target_dir / name
        await asyncio.to_thread(target_path.write_bytes, data)

        return ArtifactRef(
            uri=str(target_path),
            name=name,
            content_type=content_type,
            size_bytes=len(data),
            stage_name=stage_name,
        )

    async def load(self, uri: str) -> bytes:
        path = Path(uri)
        return await asyncio.to_thread(path.read_bytes)

    async def delete(self, uri: str) -> None:
        path = Path(uri)
        if path.exists():
            await asyncio.to_thread(path.unlink)
