"""Personal ISO-week recommendations from explicit and both implicit signals."""
import argparse
import asyncio
from datetime import datetime
import os
from prisma import Prisma
from .common import BERLIN, iso_year_week, parse_date
from .generate_weekly_recommendations import categories_for, category_songs
from .ranking import profile
from .publication import locked, recommendations, metadata
from service.db import one
from service.domain import utcnow


async def generate_user(db, user_id, on, count=2, force=False, dry_run=False):
    year, week = iso_year_week(on)
    scope = f"user:{user_id}"
    async with locked(db, f"weekly:{year}-W{week}:{scope}", dry_run=dry_run) as tx:
        # Lock serializes clear-history, opt-out, events, deletion and publication.
        row = await one(tx, "SELECT id FROM users WHERE id=? AND recommend=true FOR UPDATE", user_id)
        account = await one(tx, "SELECT userId FROM accounts WHERE userId=? AND verified=true", user_id) if row else None
        if not row or not account:
            return
        user = await tx.user.find_unique(where={"id": user_id})
        if await tx.recommendation.find_first(where={"year": year, "week": week, "scopeKey": scope}) and not (force or user.profileDirty):
            return
        cutoff = utcnow()
        p = await profile(tx, user, cutoff)
        if not p["active"]:
            if not dry_run:
                await tx.recommendation.delete_many(where={"scopeKey": scope})
                await tx.generation.delete_many(where={"scopeKey": scope})
                await metadata(tx, "weekly", f"{year}-W{week:02d}", scope, cutoff, user.profileRevision)
                await tx.user.update(where={"id": user_id}, data={"profileDirty": False})
            return
        cats = await categories_for(tx, on, p)
        result = await category_songs(tx, on, cats, count, p, user.username)
        print(f"Personal {year}-W{week:02d}: scope={scope}, count={sum(len(x[2]) for x in result)}")
        if not dry_run:
            await recommendations(tx, year, week, scope, user.username, result, cutoff, user.profileRevision)
            await tx.user.update(where={"id": user_id}, data={"profileDirty": False})


async def run(db, on, all_users=False, username=None, dirty_only=False, max_users=200, count=2, force=False, dry_run=False):
    if not 1 <= count <= 50 or not 1 <= max_users <= 10000:
        raise ValueError("Invalid batch size")
    cursor, processed, failed = 0, 0, 0
    year, week = iso_year_week(on)
    while processed < max_users:
        where = {"id": {"gt": cursor}, "recommend": True, "account": {"is": {"verified": True}}}
        if not all_users:
            where["username"] = username
        if dirty_only:
            pending = await db.query_raw("SELECT u.id FROM users u JOIN accounts a ON a.userId=u.id "
                "WHERE u.id>? AND u.recommend=true AND a.verified=true AND (u.profileDirty=true OR NOT EXISTS "
                "(SELECT 1 FROM generations g WHERE g.kind='weekly' AND g.period=? AND g.scopeKey=CONCAT('user:',u.id))) "
                "ORDER BY u.id LIMIT ?", cursor, f"{year}-W{week:02d}", min(50, max_users-processed))
            where["id"] = {"in": [x["id"] for x in pending]}
        users = await db.user.find_many(where=where, order={"id": "asc"}, take=min(50, max_users-processed))
        if not users:
            break
        for user in users:
            try:
                await generate_user(db, user.id, on, count, force, dry_run)
            except Exception as exc:
                # One bad/empty profile must not starve later accounts in this batch.
                print(f"Personal scope=user:{user.id} failed={type(exc).__name__}")
                failed += 1
            processed += 1
        cursor = users[-1].id
    if failed:
        raise RuntimeError(f"{failed} personal scopes failed; previous rows retained")


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date", default="")
    p.add_argument("--username")
    p.add_argument("--all-users", action="store_true")
    p.add_argument("--dirty-only", action="store_true")
    p.add_argument("--max-users", type=int, default=200)
    p.add_argument("--songs-per-category", type=int, default=2)
    p.add_argument("--force", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()
    if not args.all_users and not args.username:
        p.error("Provide --all-users or --username")
    db = Prisma(datasource={"url": os.environ["DATABASE_URL"]})
    await db.connect()
    try:
        await run(db, parse_date(args.date) if args.date else datetime.now(BERLIN).date(), args.all_users, args.username,
                  args.dirty_only, args.max_users, args.songs_per_category, args.force, args.dry_run)
    finally:
        await db.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
