"""Global ISO-week categories using existing dance diversity and all seasonal tags."""
import argparse
import asyncio
from dataclasses import dataclass
from datetime import datetime
import os
import random
from prisma import Prisma
from .common import BERLIN, iso_year_week, is_tag_applicable_for_date, parse_date
from .ranking import choose
from .publication import locked, recommendations
from service.domain import utcnow


@dataclass(frozen=True)
class Category:
    kind: str
    name: str


async def get_applicable_seasonal_tags(db, on):
    cursor, names = 0, []
    while True:
        rows = await db.tag.find_many(where={"id": {"gt": cursor}, "type": "Seasonal"}, order={"id": "asc"}, take=200)
        names.extend(x.tag for x in rows if is_tag_applicable_for_date(x.season, on))
        if len(rows) < 200:
            return names
        cursor = rows[-1].id


async def categories_for(db, on, personal=None):
    cats = [Category("tag", x) for x in await get_applicable_seasonal_tags(db, on)]
    dances = await db.dance.find_many(order={"id": "asc"}, take=200)
    year, week = iso_year_week(on)
    random.Random(f"{year}-W{week}").shuffle(dances)
    if personal:
        dances = [x for x in dances if x.name not in personal["badDance"]]
        dances.sort(key=lambda x: personal["dance"][x.name], reverse=True)
    used_types = set()
    for dance in dances + dances:
        if len(cats) >= 3:
            break
        if Category("dance", dance.name) in cats:
            continue
        if dance.type in used_types and len(used_types) < len({x.type for x in dances}):
            continue
        cats.append(Category("dance", dance.name))
        used_types.add(dance.type)
    return cats


async def category_songs(db, on, cats, count, personal=None, username=None):
    used, result = set(), []
    for cat in cats:
        constraint = {"songTags": {"some": {"tagName": cat.name}}} if cat.kind == "tag" else {"danceSongs": {"some": {"danceName": cat.name, "rating": {"gte": 1}}}}
        if username:
            constraint["feedbacks"] = {"none": {"username": username, "value": -1}}
        ids = await choose(db, on, count, constraint, personal, used)
        used.update(ids)
        result.append((cat.kind, cat.name, ids))
    return result


async def generate(db, on, count=2, force=False, dry_run=False):
    if not 1 <= count <= 50:
        raise ValueError("songs-per-category must be 1..50")
    year, week = iso_year_week(on)
    async with locked(db, f"weekly:{year}-W{week}:global", dry_run=dry_run) as tx:
        if await tx.recommendation.find_first(where={"year": year, "week": week, "scopeKey": "global", "username": None}) and not force:
            return
        cutoff = utcnow()
        result = await category_songs(tx, on, await categories_for(tx, on), count)
        if not any(ids for _, _, ids in result):
            raise RuntimeError("Empty global candidate pool")
        print(f"Global {year}-W{week:02d}: {sum(len(x[2]) for x in result)} songs in {len(result)} categories")
        if not dry_run:
            await recommendations(tx, year, week, "global", None, result, cutoff)


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date", default="")
    p.add_argument("--songs-per-category", type=int, default=2)
    p.add_argument("--force", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()
    db = Prisma(datasource={"url": os.environ["DATABASE_URL"]})
    await db.connect()
    try:
        await generate(db, parse_date(args.date) if args.date else datetime.now(BERLIN).date(), args.songs_per_category, args.force, args.dry_run)
    finally:
        await db.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
