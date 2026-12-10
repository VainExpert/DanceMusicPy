from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
import json
import os
from pathlib import Path
import subprocess
import shutil
import sys
from uuid import uuid4

from httpx import AsyncClient, ASGITransport
import pytest

from conftest import account
from helpers.retention import purge_database, purge_files, prune_legacy_manifest
from service.application import create_app
from service.config import Settings
from service.domain import utcnow
from service.legal import LEGAL_VERSION, documents
from scripts.build_website import build, outputs


@pytest.fixture
def tmp_path():
    # Inherit workspace permissions: pytest's private Windows temp ACL is not
    # accessible to the restricted desktop test process on this host.
    workspace = Path(__file__).resolve().parents[1]
    parent = workspace / '.test-runs'
    directory = parent / ('files-' + uuid4().hex)
    directory.mkdir(parents=True, mode=0o755)
    try:
        yield directory
    finally:
        resolved = directory.resolve()
        if not resolved.is_relative_to(parent.resolve()):
            raise RuntimeError('Refusing cleanup outside the test workspace')
        shutil.rmtree(resolved)


async def test_registration_enforces_versions_and_keeps_original_acceptance(api, db):
    data = {'email': 'legal@example.test', 'password': 'a-long-test-password'}
    assert (await api.post('/api/v1/auth/register', json=data)).status_code == 422
    registration = {**data, 'termsAccepted': True, 'termsVersion': LEGAL_VERSION, 'privacyNoticeVersion': LEGAL_VERSION}
    result = await api.post('/api/v1/auth/register', json={**registration, 'termsAccepted': False})
    assert result.status_code == 400 and result.json()['error']['code'] == 'terms_acceptance_required'
    assert (await api.post('/api/v1/auth/register', json={**registration, 'termsAccepted': 'true'})).status_code == 422
    assert (await api.post('/api/v1/auth/register', json={**registration, 'termsVersion': 'outdated'})).status_code == 409
    assert (await api.post('/api/v1/auth/register', json={**registration, 'privacyNoticeVersion': 'outdated'})).status_code == 409
    assert await db.client.account.count() == 0 and api.mail == {}
    assert (await api.post('/api/v1/auth/register', json=registration)).status_code == 202
    created = await db.client.account.find_unique(where={'email': data['email']})
    assert created.termsVersion == created.privacyNoticeVersion == LEGAL_VERSION
    assert created.termsAcceptedAt is not None and created.termsAcceptedAt <= utcnow()
    assert (await api.post('/api/v1/auth/register', json=registration)).status_code == 202
    repeated = await db.client.account.find_unique(where={'email': data['email']})
    assert repeated.termsAcceptedAt == created.termsAcceptedAt
    # Existing legacy accounts are never assigned an invented acceptance timestamp.
    await db.client.account.update(where={'email': data['email']}, data={'verified': True, 'termsVersion': None, 'termsAcceptedAt': None, 'privacyNoticeVersion': None})
    assert (await api.post('/api/v1/auth/register', json=registration)).status_code == 202
    assert (await db.client.account.find_unique(where={'email': data['email']})).termsAcceptedAt is None


async def test_retention_drains_batches_and_preserves_account_preferences_votes(api, db, monkeypatch):
    headers, _ = await account(api)
    me = (await api.get('/api/v1/me', headers=headers)).json()
    await api.patch('/api/v1/me', headers=headers, json={'selectedGenres': ['Pop']})
    await api.put('/api/v1/me/feedback/songs/42', headers=headers, json={'value': 1})
    owner = await db.client.user.find_unique(where={'id': me['id']})
    now = utcnow().replace(microsecond=0)
    cutoff = now - timedelta(days=30)
    for days in (31, 32, 33, 34, 35, 30, 29):
        await db.client.songinteraction.create(data={'userId': owner.id, 'songId': 42, 'type': 'song_click',
            'source': 'test', 'clientEventId': str(uuid4()), 'occurredAt': now - timedelta(days=days)})
    await db.client.logentry.create(data={'username': owner.username, 'songId': 42, 'time': now - timedelta(days=31)})
    await db.client.recommendation.create(data={'username': owner.username, 'scopeKey': f'user:{owner.id}',
        'year': 2026, 'week': 46, 'songId': 42})
    await db.client.jobrun.create(data={'id': str(uuid4()), 'job': 'dirty', 'status': 'success', 'startedAt': now-timedelta(days=31)})
    from service import me as me_service
    monkeypatch.setattr(me_service, 'utcnow', lambda: now)
    assert len((await api.get('/api/v1/me/history', headers=headers)).json()['items']) == 1
    counts = await purge_database(db.client, cutoff, batch_size=2)
    assert counts == {'history': 6, 'legacyHistory': 1, 'jobRuns': 1}
    assert await db.client.songinteraction.count() == 1
    assert await db.client.recommendation.count(where={'username': owner.username}) == 0
    assert await db.client.account.count() == 1 and await db.client.songfeedback.count() == 1
    preserved = await db.client.user.find_unique(where={'id': owner.id})
    assert json.loads(preserved.selectedGenres) == ['pop'] and preserved.profileDirty
    assert (await purge_database(db.client, cutoff, batch_size=2)) == {'history': 0, 'legacyHistory': 0, 'jobRuns': 0}


def test_retention_rejects_an_old_365_day_configuration(monkeypatch):
    monkeypatch.delenv('HISTORY_RETENTION_DAYS', raising=False)
    assert Settings.from_env().history_days == 30
    monkeypatch.setenv('HISTORY_RETENTION_DAYS', '365')
    with pytest.raises(ValueError, match='between 1 and 30'):
        Settings.from_env()


def test_expired_files_and_legacy_log_records_are_removed_without_touching_other_data(tmp_path):
    now = datetime.now(timezone.utc)
    cutoff = now-timedelta(days=30)
    for name, age in (('expired.log', 31), ('recent.log', 29), ('keep.txt', 90)):
        target = tmp_path/name
        target.write_text(name)
        os.utime(target, (now.timestamp()-age*86400,)*2)
    assert purge_files(tmp_path, cutoff, ('*.log',)) == 1
    assert (tmp_path/'recent.log').exists() and (tmp_path/'keep.txt').exists()
    # Copying an old encrypted backup must not reset its retention clock.
    stamp = (now-timedelta(days=40)).strftime('%Y%m%dT%H%M%SZ')
    (tmp_path/f'dancemusic-{stamp}.sql.gz.age').write_text('encrypted fixture')
    assert purge_files(tmp_path, cutoff, ('*.sql.gz.age',)) == 1
    manifest = tmp_path/'runs.jsonl'
    manifest.write_text('\n'.join([json.dumps({'startedAt': (now-timedelta(days=31)).isoformat()}),
        json.dumps({'startedAt': now.isoformat()}), 'broken JSON', '{"startedAt": null}']), encoding='utf-8')
    prune_legacy_manifest(manifest, cutoff)
    assert [json.loads(line)['startedAt'] for line in manifest.read_text().splitlines()] == [now.isoformat()]
    with pytest.raises(ValueError):
        purge_files(Path(tmp_path.anchor), cutoff, ('*.log',))


def test_file_retention_runs_without_a_database(tmp_path):
    backups, jobs = tmp_path/'backups', tmp_path/'jobs'
    backups.mkdir()
    jobs.mkdir()
    old = backups/'fixture.sql.gz.age'
    old.write_text('encrypted fixture')
    os.utime(old, ((datetime.now(timezone.utc)-timedelta(days=31)).timestamp(),)*2)
    env = {**os.environ, 'DATABASE_URL': '', 'BACKUP_DIR': str(backups), 'JOB_OUTPUT_DIR': str(jobs)}
    env.pop('SERVER_LOG_DIR', None)
    result = subprocess.run([sys.executable, '-m', 'helpers.retention', '--files-only'], cwd=Path(__file__).resolve().parents[1],
                            env=env, text=True, capture_output=True, check=True)
    assert json.loads(result.stdout)['backups'] == 1 and not old.exists()


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.local = []
        self.loaded = []
    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        for key in ('href', 'src'):
            if attrs.get(key, '').startswith('/'):
                self.local.append(attrs[key])
        if tag in ('script', 'img') or (tag == 'link' and attrs.get('rel') in {'stylesheet', 'icon', 'preload'}):
            self.loaded += [attrs[k] for k in ('href', 'src') if k in attrs]


def test_site_build_contains_identical_legal_texts_and_no_broken_local_links(tmp_path):
    assert build(tmp_path) >= 14
    assert build(tmp_path, check=True) >= 14
    expected = outputs()
    for name, content in expected.items():
        if not name.endswith('.html'):
            continue
        parser = Links()
        parser.feed(content.decode())
        for value in parser.local:
            value = value.split('#')[0]
            destination = value.lstrip('/') + ('index.html' if value.endswith('/') else '')
            assert destination in expected, (name, value)
        assert all(not value.startswith(('http:', 'https:', '//')) for value in parser.loaded)
    assert documents()['version'] == LEGAL_VERSION
    for document in documents()['documents']:
        text = expected[f'{document["id"]}/index.html'].decode()
        assert document['title'] in text and 'Tom Böhlke-Maier' in text
        assert f'/legal/{LEGAL_VERSION}/{document["id"]}/' in text
    landing = expected['index.html'].decode()
    assert 'Bald verfügbar' in landing and 'dancesongs.vain-software.de' in landing
    assert 'open.spotify.com' not in landing


async def test_public_policies_and_metadata_do_not_require_a_database_or_account():
    app = create_app(Settings(public_url='https://dancesongs.vain-software.de'), database=object())
    async with AsyncClient(transport=ASGITransport(app), base_url='https://test') as client:
        for path in ('/', '/privacy/', '/terms/', '/imprint/', '/account-deletion/', f'/legal/{LEGAL_VERSION}/terms/'):
            response = await client.get(path)
            assert response.status_code == 200 and 'text/html' in response.headers['content-type']
        metadata = (await client.get('/api/v1/legal')).json()
        assert metadata['termsVersion'] == LEGAL_VERSION
        assert metadata['privacyUrl'] == 'https://dancesongs.vain-software.de/privacy/'
