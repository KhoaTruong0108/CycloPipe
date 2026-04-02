from __future__ import annotations

from ...core.context import ArtifactRef
from ...interfaces.artifact import ArtifactRegistry


class S3ArtifactRegistry(ArtifactRegistry):
    """Optional S3 artifact registry with lazy dependency import.

    Full S3 behavior is deferred; this class provides dependency-safe scaffolding.
    """

    def __init__(self, bucket: str, prefix: str = "snapflow") -> None:
        self._bucket = bucket
        self._prefix = prefix.strip("/")
        self._import_aiobotocore_module()

    async def save(
        self,
        data: bytes,
        name: str,
        content_type: str,
        correlation_id: str,
        stage_name: str,
    ) -> ArtifactRef:
        raise NotImplementedError("S3ArtifactRegistry.save is not implemented yet")

    async def load(self, uri: str) -> bytes:
        raise NotImplementedError("S3ArtifactRegistry.load is not implemented yet")

    async def delete(self, uri: str) -> None:
        raise NotImplementedError("S3ArtifactRegistry.delete is not implemented yet")

    @staticmethod
    def _import_aiobotocore_module() -> None:
        try:
            import aiobotocore  # noqa: F401
        except ImportError as exc:
            raise RuntimeError("aiobotocore package is required for S3ArtifactRegistry") from exc
