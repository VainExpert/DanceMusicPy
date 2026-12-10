"""Explicit post-migration lookup-key backfill and feedback audit. Never re-enrich."""
import argparse
import asyncio
import os
from prisma import Prisma
from service.domain import normalize


async def run(db, apply=False, legacy_sums_verified=False):
    for table, name in (("artist", "name"), ("song", "title")):
        model, cursor, changed = getattr(db, table), 0, 0
        while True:
            rows = await model.find_many(where={"id": {"gt": cursor}}, order={"id": "asc"}, take=500)
            for row in rows:
                key = normalize(getattr(row, name))
                if len(key) > 191:
                    raise ValueError(f"Normalized {table} key exceeds index limit at ID {row.id}")
                if key != row.lookupKey:
                    changed += 1
                    if apply:
                        await model.update(where={"id": row.id}, data={"lookupKey": key})
            if len(rows) < 500:
                break
            cursor = rows[-1].id
        print(f"{table}: {changed} lookup keys {'updated' if apply else 'need update'}")
    for table, fb, key, target in (("songs", "songfeedback", "song_id", "id"), ("dances", "dancefeedback", "dance_name", "name")):
        invalid = await db.query_raw(f"SELECT COUNT(*) AS n FROM {fb} WHERE value NOT IN (-1,1)")
        # Legacy aggregate residuals are retained. Only impossible sums/counts require explicit reconciliation.
        bad = await db.query_raw(f"SELECT e.id FROM {table} e LEFT JOIN "
            f"(SELECT {key} AS entity,COUNT(*) AS n,SUM(value) AS total FROM {fb} GROUP BY {key}) f ON f.entity=e.{target} "
            "WHERE e.votes<COALESCE(f.n,0) OR ABS(e.avgScore)>e.votes "
            "OR ABS(e.avgScore-COALESCE(f.total,0))>e.votes-COALESCE(f.n,0) LIMIT 20")
        if int(invalid[0]["n"]) or bad:
            raise RuntimeError(f"Unreconciled legacy {table} feedback. Preserve inventory; operator must map original scale before serving.")
        residual = await db.query_raw(f"SELECT COUNT(*) AS n FROM {table} e LEFT JOIN "
            f"(SELECT {key} AS entity,COUNT(*) AS n FROM {fb} GROUP BY {key}) f ON f.entity=e.{target} "
            "WHERE e.votes>COALESCE(f.n,0)")
        if int(residual[0]["n"]) and not legacy_sums_verified:
            raise RuntimeError(f"{table}: unrepresented legacy votes require scale evidence. Use --legacy-score-sums-verified only after confirming stored totals are like/dislike sums.")
    print("Feedback sums/counts valid; legitimate residual legacy votes preserved.")


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--apply", action="store_true")
    p.add_argument("--legacy-score-sums-verified", action="store_true")
    args = p.parse_args()
    db = Prisma(datasource={"url": os.environ["DATABASE_URL"]})
    await db.connect()
    try:
        await run(db, args.apply, args.legacy_score_sums_verified)
    finally:
        await db.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
