"""Rehearse adoption with representative pre-integration enriched rows, not a schema push."""
import os
from pathlib import Path
from urllib.parse import urlparse, urlunparse
from uuid import uuid4
import pytest
from prisma import Prisma
from scripts.inventory import inventory


async def statements(db, file):
    import re
    sql = file.read_text(encoding="utf-8")
    sql = re.sub(r"/\*.*?\*/", "", sql, flags=re.S)
    sql = re.sub(r"--[^\n]*", "", sql)
    for statement in sql.split(";"):
        if statement.strip():
            await db.execute_raw(statement)


async def test_adopt_enriched_database_without_changing_ids_or_metadata():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Disposable MySQL required")
    parsed = urlparse(url)
    if not parsed.path.endswith("_test") or parsed.hostname not in {"localhost", "127.0.0.1", "mysql-test"}:
        pytest.fail("Unsafe fixture URL")
    name = "dm_adoption_" + uuid4().hex + "_test"
    admin = Prisma(datasource={"url": url})
    await admin.connect()
    await admin.execute_raw(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
    db = Prisma(datasource={"url": urlunparse(parsed._replace(path="/"+name))})
    await db.connect()
    try:
        root = Path(__file__).resolve().parents[1]
        for migration in sorted((root / "migrations").glob("202602*/migration.sql")):
            await statements(db, migration)
        await db.execute_raw("INSERT INTO artists(id,name) VALUES (17,'Enriched Artist')")
        await db.execute_raw("INSERT INTO users(id,username) VALUES (12,'legacy_guest')")
        await db.execute_raw("INSERT INTO dances(id,name,meter,bpm,mpm,type) VALUES (9,'Rumba','4/4','100-112','25-28','Latin')")
        await db.execute_raw("INSERT INTO songs(id,title,image,artist_id,`release`,avgScore,votes,checked,appleMusicUrl,spotifyUrl,youtubeUrl,genre) "
            "VALUES (73,'Enriched Track','https://example.test/cover.jpg',17,'2020-01-01',1,1,true,'https://example.test/apple','https://example.test/spotify','https://example.test/youtube','Pop')")
        await db.execute_raw("INSERT INTO dancesongs(id,songId,dance_name,rating) VALUES (19,73,'Rumba',8)")
        await db.execute_raw("INSERT INTO tags(id,tag,season,type) VALUES (8,'Winter','12-2','Seasonal')")
        await db.execute_raw("INSERT INTO songtags(id,tag,song_id) VALUES (18,'Winter',73)")
        await db.execute_raw("INSERT INTO songfeedback(username,song_id,value,updated_at) VALUES ('legacy_guest',73,1,UTC_TIMESTAMP(3))")
        await db.execute_raw("INSERT INTO recommendations(year,week,dance_name,song_id,username) VALUES (2026,45,'Rumba',73,'legacy_guest'),(2026,45,'Rumba',73,NULL)")
        before = await inventory(db)
        await statements(db, root / "migrations/202611110001_integration/migration.sql")
        after = await inventory(db)
        assert before["tables"] == after["tables"]
        rows = await db.query_raw("SELECT scopeKey FROM recommendations ORDER BY id")
        assert [x["scopeKey"] for x in rows] == ["user:12", "global"]
        assert (await db.song.find_unique(where={"id": 73})).album is None
    finally:
        await db.disconnect()
        await admin.execute_raw(f"DROP DATABASE `{name}`")
        await admin.disconnect()
