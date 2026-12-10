"""Period/scope locking and atomic publication for the existing generators."""
from contextlib import asynccontextmanager
from datetime import timedelta
from service.domain import ALGORITHM, utcnow
from service.db import one


@asynccontextmanager
async def locked(db, name, dry_run=False):
    if dry_run:
        async with db.tx(timeout=timedelta(seconds=300)) as tx:
            yield tx
        return
    if not await one(db, "SELECT name FROM job_locks WHERE name=?", name):
        await db.execute_raw("INSERT IGNORE INTO job_locks(name) VALUES (?)", name)
    async with db.tx(timeout=timedelta(seconds=300)) as tx:
        try:
            await tx.query_raw("SELECT name FROM job_locks WHERE name=? FOR UPDATE NOWAIT", name)
        except Exception:
            raise RuntimeError("Generation already running, or job-lock privileges unavailable") from None
        yield tx


async def metadata(tx, kind, period, scope, cutoff, revision=None):
    key = {"kind_period_scopeKey": {"kind": kind, "period": period, "scopeKey": scope}}
    values = {"generatedAt": utcnow(), "algorithmVersion": ALGORITHM, "sourceCutoff": cutoff, "profileRevision": revision}
    await tx.generation.upsert(where=key, data={"create": {"kind": kind, "period": period, "scopeKey": scope, **values}, "update": values})


async def recommendations(tx, year, week, scope, username, categories, cutoff, revision=None):
    if not any(ids for _, _, ids in categories):
        raise RuntimeError("Empty candidate pool; previous publication retained")
    await tx.recommendation.delete_many(where={"year": year, "week": week, "scopeKey": scope, "username": username})
    position = 0
    for kind, name, ids in categories:
        for sid in ids:
            position += 1
            await tx.recommendation.create(data={"year": year, "week": week, "scopeKey": scope, "username": username,
                "songId": sid, "categoryKey": f"{kind}:{name}", "position": position,
                **({"categoryT": name} if kind == "tag" else {"categoryD": name})})
    await metadata(tx, "weekly", f"{year}-W{week:02d}", scope, cutoff, revision)
