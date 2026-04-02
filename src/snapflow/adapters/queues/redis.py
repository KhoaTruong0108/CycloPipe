from __future__ import annotations

import json
from uuid import uuid4

from ...interfaces.queue import QueueAdapter


class RedisQueueAdapter(QueueAdapter):
    """Optional Redis adapter with lazy dependency import.

    This adapter intentionally keeps a simple implementation for V1 and loads redis only
    when instantiated.
    """

    def __init__(self, url: str, namespace: str = "snapflow") -> None:
        self._url = url
        self._namespace = namespace
        redis_module = self._import_redis_module()
        self._client = redis_module.from_url(url, decode_responses=True)

    async def put(self, queue_name: str, correlation_id: str) -> None:
        claim_id = str(uuid4())
        payload = json.dumps({"claim_id": claim_id, "correlation_id": correlation_id})
        await self._client.rpush(self._queue_key(queue_name), payload)

    async def claim(self, queue_name: str, visibility_timeout_ms: int = 30_000) -> tuple[str, str] | None:
        payload = await self._client.lpop(self._queue_key(queue_name))
        if payload is None:
            return None

        parsed = json.loads(payload)
        claim_id = str(parsed["claim_id"])
        correlation_id = str(parsed["correlation_id"])

        await self._client.hset(self._claims_key(), claim_id, correlation_id)
        await self._client.hset(self._claim_to_queue_key(), claim_id, queue_name)
        # V1: no automatic visibility timeout restore in Redis adapter yet.
        _ = visibility_timeout_ms
        return (correlation_id, claim_id)

    async def ack(self, claim_id: str) -> None:
        await self._client.hdel(self._claims_key(), claim_id)
        await self._client.hdel(self._claim_to_queue_key(), claim_id)

    async def nack(self, claim_id: str) -> None:
        correlation_id = await self._client.hget(self._claims_key(), claim_id)
        if correlation_id is None:
            return

        queue_name = await self._client.hget(self._claim_to_queue_key(), claim_id)
        if queue_name is not None:
            payload = json.dumps({"claim_id": claim_id, "correlation_id": correlation_id})
            await self._client.lpush(self._queue_key(str(queue_name)), payload)

        await self._client.hdel(self._claims_key(), claim_id)
        await self._client.hdel(self._claim_to_queue_key(), claim_id)

    async def depth(self, queue_name: str) -> int:
        size = await self._client.llen(self._queue_key(queue_name))
        return int(size)

    async def close(self) -> None:
        await self._client.close()

    def _queue_key(self, queue_name: str) -> str:
        return f"{self._namespace}:queue:{queue_name}"

    def _claims_key(self) -> str:
        return f"{self._namespace}:claims"

    def _claim_to_queue_key(self) -> str:
        return f"{self._namespace}:claim_to_queue"

    @staticmethod
    def _import_redis_module():
        try:
            from redis import asyncio as redis_async
        except ImportError as exc:
            raise RuntimeError("redis package is required for RedisQueueAdapter") from exc
        return redis_async
