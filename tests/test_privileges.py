from datetime import date
from pathlib import Path
import os
import re
from urllib.parse import urlparse, urlunparse
from uuid import uuid4
import pytest
from prisma.errors import PrismaError
from httpx import AsyncClient, ASGITransport
from conftest import account
from service.db import Database
from service.config import Settings
from service.application import create_app
from helpers.generate_weekly_recommendations import generate
from helpers.generate_user_weekly_recommendations import generate_user


async def test_separate_runtime_database_privileges(api, db):
    headers, _ = await account(api)
    user = (await api.get('/api/v1/me', headers=headers)).json()
    await api.patch('/api/v1/me', headers=headers, json={'selectedDanceIds': [3]})
    parsed = urlparse(os.environ['TEST_DATABASE_URL'])
    suffix = uuid4().hex[:8]
    names = {role: f'dm_{role}_{suffix}' for role in ('api', 'jobs', 'enrich', 'migrate')}
    sql = (Path(__file__).resolve().parents[1]/'deploy/roles.sql.example').read_text()
    sql = re.sub(r'--[^\n]*', '', sql).replace('dancemusic.', parsed.path.lstrip('/')+'.')
    for role, name in names.items():
        sql = sql.replace(f"'dm_{role}'", f"'{name}'")
    sql = sql.replace('REPLACE_WITH_DIFFERENT_RANDOM_HEX', 'integration-only-42').replace('REPLACE_WITH_RANDOM_HEX', 'integration-only-42')
    clients = []
    try:
        for statement in sql.split(';'):
            if statement.strip(): await db.client.execute_raw(statement)
        async def runtime(role):
            netloc = f"{names[role]}:integration-only-42@{parsed.hostname}:{parsed.port}"
            client = Database(urlunparse(parsed._replace(netloc=netloc)))
            await client.connect()
            clients.append(client)
            return client
        jobs = await runtime('jobs')
        await generate(jobs.client, date(2026,12,31), force=True)
        await generate_user(jobs.client, user['id'], date(2026,12,31), force=True)
        from datetime import timedelta
        from service.domain import utcnow
        from helpers.retention import purge_database
        await db.client.songinteraction.create(data={'userId': user['id'], 'songId': 42, 'type': 'song_click',
            'clientEventId': str(uuid4()), 'source': 'test', 'occurredAt': utcnow()-timedelta(days=31)})
        assert (await purge_database(jobs.client, utcnow()-timedelta(days=30)))['history'] == 1
        with pytest.raises(PrismaError):
            await jobs.client.query_raw('SELECT passwordHash FROM accounts')
        enrich = await runtime('enrich')
        await enrich.client.song.update(where={'id': 42}, data={'album': 'Updated metadata'})
        with pytest.raises(PrismaError):
            await enrich.client.query_raw('SELECT * FROM song_interactions')
        api_db = await runtime('api')
        runtime_app = create_app(Settings(), api_db)
        async with AsyncClient(transport=ASGITransport(runtime_app), base_url='https://runtime') as client:
            assert (await client.get('/api/v1/songs/42')).status_code == 200
            result = await client.put('/api/v1/me/feedback/songs/42', headers=headers, json={'value': 1})
            assert result.status_code == 200, result.text
        with pytest.raises(PrismaError):
            await api_db.client.song.update(where={'id': 42}, data={'title': 'Forbidden catalog modification'})
    finally:
        for client in clients: await client.disconnect()
        for name in names.values(): await db.client.execute_raw(f"DROP USER IF EXISTS '{name}'@'%'")
