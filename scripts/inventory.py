"""Read-only adoption inventory. No credentials, tokens or private history are exported."""
import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
from prisma import Prisma

CATALOG = ["artists", "songs", "dances", "dancesongs", "tags", "songtags"]
TABLES = CATALOG + ["users", "dancescores", "songfeedback", "dancefeedback", "logentries", "charts", "recommendations"]
ORIGINAL_COLUMNS = {
    "artists": "id,name",
    "songs": "id,title,image,artist_id,`release`,avgScore,votes,checked,appleMusicUrl,spotifyUrl,youtubeUrl,shazam,genre",
    "users": "id,username,logging,recommend,recordDuration,language",
    "recommendations": "id,year,week,dance_name,tag,song_id,username",
}


async def inventory(db):
    result = {"server": await db.query_raw("SELECT VERSION() AS version"), "tables": {}}
    result["columns"] = await db.query_raw("SELECT TABLE_NAME AS tableName,COLUMN_NAME AS columnName,COLUMN_TYPE AS columnType,IS_NULLABLE AS nullable "
        "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() ORDER BY TABLE_NAME,ORDINAL_POSITION")
    for table in TABLES:
        counts = await db.query_raw(f"SELECT COUNT(*) AS count, MIN(id) AS minId, MAX(id) AS maxId FROM `{table}`")
        result["tables"][table] = counts[0]
        hasher, last = hashlib.sha256(), 0
        # Only hashes leave this process, including for legacy settings/feedback/history.
        columns = ORIGINAL_COLUMNS.get(table, "*")
        while True:
            rows = await db.query_raw(f"SELECT {columns} FROM `{table}` WHERE id>? ORDER BY id LIMIT 500", last)
            for row in rows:
                hasher.update(json.dumps(row, sort_keys=True, default=str, ensure_ascii=False).encode())
            if len(rows) < 500:
                break
            last = rows[-1]["id"]
        result["tables"][table]["sha256"] = hasher.hexdigest()
    result["duplicateDanceLinks"] = await db.query_raw("SELECT songId,dance_name,COUNT(*) AS count FROM dancesongs GROUP BY songId,dance_name HAVING COUNT(*)>1 LIMIT 100")
    result["invalidFeedback"] = {}
    for table in ("songfeedback", "dancefeedback"):
        result["invalidFeedback"][table] = await db.query_raw(f"SELECT value,COUNT(*) AS count FROM {table} GROUP BY value")
    return result


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    parser.add_argument("--compare")
    args = parser.parse_args()
    if not os.getenv("DATABASE_URL"):
        raise SystemExit("Set DATABASE_URL through the operator's environment")
    db = Prisma(datasource={"url": os.environ["DATABASE_URL"]})
    try:
        await db.connect()
        result = await inventory(db)
        Path(args.out).write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
        if args.compare:
            before = json.loads(Path(args.compare).read_text(encoding="utf-8"))
            if before["tables"] != result["tables"]:
                raise SystemExit("Preservation comparison changed; inspect inventories before proceeding")
        print("Inventory saved; no database writes performed.")
    finally:
        if db.is_connected():
            await db.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
