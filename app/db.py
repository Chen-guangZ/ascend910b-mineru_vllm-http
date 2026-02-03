import asyncpg
from typing import Any


class DB:
    def __init__(self, dsn: str):
        self._dsn = dsn
        self.pool: asyncpg.Pool | None = None

    async def connect(self) -> None:
        self.pool = await asyncpg.create_pool(self._dsn, min_size=1, max_size=10)

    async def close(self) -> None:
        if self.pool:
            await self.pool.close()
            self.pool = None

    async def fetchrow(self, sql: str, *args: Any):
        assert self.pool
        async with self.pool.acquire() as conn:
            return await conn.fetchrow(sql, *args)

    async def fetch(self, sql: str, *args: Any):
        assert self.pool
        async with self.pool.acquire() as conn:
            return await conn.fetch(sql, *args)

    async def execute(self, sql: str, *args: Any):
        assert self.pool
        async with self.pool.acquire() as conn:
            return await conn.execute(sql, *args)

    async def transaction(self):
        assert self.pool
        conn = await self.pool.acquire()
        tx = conn.transaction()
        await tx.start()
        return conn, tx
