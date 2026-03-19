from pipeline.store.memory import InMemoryStore

__all__ = ["InMemoryStore"]

try:
	from pipeline.store.sqlite import SqliteStore

	__all__.append("SqliteStore")
except ModuleNotFoundError:
	# SQLite backend is optional.
	pass

try:
	from pipeline.store.postgres import PostgresStore

	__all__.append("PostgresStore")
except ModuleNotFoundError:
	# PostgreSQL backend is optional.
	pass