"""Monthly community charts; cumulative current votes with actual snapshot cutoff."""
import argparse
import asyncio
import os
from prisma import Prisma
from .common import BERLIN, last_complete_month, parse_year_month, prev_month
from .ranking import choose
from .publication import locked, metadata
from service.domain import utcnow


async def generate(db, target, top=30, force=False, dry_run=False):
    if not 1 <= top <= 200:
        raise ValueError("top must be 1..200")
    period = f"{target.year}-{target.month:02d}"
    async with locked(db, "charts:"+period, dry_run=dry_run) as tx:
        if await tx.chart.find_first(where={"year": target.year, "month": target.month}) and not force:
            print(f"Chart {period} already published; use --force for deliberate regeneration.")
            return
        cutoff = utcnow()
        # Signal cutoff is today, even for a backfill; never claim month-end reconstruction.
        from datetime import datetime
        ids = await choose(tx, datetime.now(BERLIN).date(), top)
        if not ids:
            raise RuntimeError("Empty candidate pool; previous chart retained")
        previous = prev_month(target)
        old = await tx.chart.find_many(where={"year": previous.year, "month": previous.month}, take=200)
        positions = {x.songId: x.placement for x in old}
        print(f"Chart {period}: {len(ids)} rows; cumulative signal cutoff {cutoff.isoformat()}")
        if dry_run:
            return
        await tx.chart.delete_many(where={"year": target.year, "month": target.month})
        for position, sid in enumerate(ids, 1):
            await tx.chart.create(data={"year": target.year, "month": target.month, "songId": sid, "placement": position, "previous": positions.get(sid)})
        await metadata(tx, "charts", period, "global", cutoff)


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--month", default="")
    p.add_argument("--top", type=int, default=30)
    p.add_argument("--force", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()
    db = Prisma(datasource={"url": os.environ["DATABASE_URL"]})
    await db.connect()
    try:
        await generate(db, parse_year_month(args.month) if args.month else last_complete_month(), args.top, args.force, args.dry_run)
    finally:
        await db.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
