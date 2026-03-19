from pipeline.queues.memory import MemoryQueue

__all__ = ["MemoryQueue"]

try:
	from pipeline.queues.redis import RedisStreamQueue

	__all__.append("RedisStreamQueue")
except ModuleNotFoundError:
	# Redis is optional; memory queue remains available without it.
	pass