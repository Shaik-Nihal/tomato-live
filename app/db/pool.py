from pathlib import Path

import asyncpg

from app.config import Settings

_SCHEMA_PATH = Path(__file__).with_name("schema.sql")
# Arbitrary stable int64 key used to serialize migrations across concurrent startups.
_MIGRATION_ADVISORY_LOCK_ID = 7_341_902_115


class Database:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None

    async def connect(self, min_size: int = 2, max_size: int = 16) -> None:
        self._pool = await asyncpg.create_pool(
            dsn=self._dsn,
            min_size=min_size,
            max_size=max_size,
            command_timeout=15,
        )

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    @property
    def pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("Database pool is not initialized")
        return self._pool

    async def migrate(self) -> None:
        sql = _SCHEMA_PATH.read_text(encoding="utf-8")
        async with self.pool.acquire() as conn:
            await conn.execute("SELECT pg_advisory_lock($1)", _MIGRATION_ADVISORY_LOCK_ID)
            try:
                await conn.execute(sql)
            finally:
                await conn.execute("SELECT pg_advisory_unlock($1)", _MIGRATION_ADVISORY_LOCK_ID)

    async def ping(self) -> bool:
        try:
            async with self.pool.acquire() as conn:
                val = await conn.fetchval("SELECT 1")
                return val == 1
        except Exception:
            return False


def create_database(settings: Settings) -> Database:
    return Database(settings.database_url)
