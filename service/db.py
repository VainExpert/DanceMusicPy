from contextlib import asynccontextmanager
from datetime import timedelta
from prisma import Prisma


class Database:
    def __init__(self, url):
        self.client = Prisma(datasource={"url": url})

    async def connect(self):
        await self.client.connect(timeout=timedelta(seconds=10))

    async def disconnect(self):
        await self.client.disconnect()

    @asynccontextmanager
    async def transaction(self, seconds=15, wait_seconds=5):
        async with self.client.tx(max_wait=timedelta(seconds=wait_seconds), timeout=timedelta(seconds=seconds)) as tx:
            yield tx


async def one(db, sql, *params):
    rows = await db.query_raw(sql, *params)
    return rows[0] if rows else None


async def lock_user(tx, user_id):
    return await one(tx, "SELECT * FROM users WHERE id = ? FOR UPDATE", user_id)


async def dirty(tx, user_id):
    await tx.execute_raw("UPDATE users SET profileRevision = profileRevision + 1, profileDirty = true WHERE id = ?", user_id)


async def invalidate(tx, user_id, username):
    await tx.recommendation.delete_many(where={"username": username})
    await tx.generation.delete_many(where={"scopeKey": f"user:{user_id}"})
    await dirty(tx, user_id)
