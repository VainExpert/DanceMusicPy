import os
from urllib.parse import urlparse, parse_qs
import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport
from service.config import Settings
from service.db import Database
from service.application import create_app
from service import auth
from service.legal import LEGAL_VERSION
from scripts.prepare_catalog import run


@pytest_asyncio.fixture
async def db():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL to a migrated disposable MySQL database ending _test")
    parsed = urlparse(url)
    if not parsed.path.endswith("_test") or parsed.hostname not in {"127.0.0.1", "localhost", "mysql-test"}:
        pytest.fail("Refusing destructive fixture cleanup outside a named disposable local test database")
    database = Database(url)
    await database.connect()
    # These rows exist only in the explicitly selected disposable fixture.
    for name in ("jobrun", "generation", "refreshtoken", "session", "accounttoken", "songinteraction", "account", "recommendation", "logentry", "dancescore", "songfeedback", "dancefeedback", "songtag", "chart", "dancesong", "song", "artist", "dance", "tag", "user"):
        await getattr(database.client, name).delete_many()
    client = database.client
    await client.artist.create(data={"id": 7, "name": "Beyoncé / AC.DC"})
    await client.artist.create(data={"id": 8, "name": "Other Artist"})
    await client.dance.create(data={"id": 3, "name": "Rumba", "type": "Latin", "meter": "4/4", "bpm": "100-112", "mpm": "25-28"})
    await client.tag.create(data={"tag": "Winter", "season": "12-2", "type": "Seasonal"})
    for sid, title, artist, genre in [(42, "A Song (Live)", 7, "Pop"), (43, "A Song", 7, "Pop"), (44, "Other", 8, "Rock"), (45, "Again", 7, "Pop")]:
        await client.song.create(data={"id": sid, "title": title, "artistId": artist, "genre": genre, "checked": False,
            "image": "", "spotifyUrl": "https://open.spotify.com/track/example", "appleMusicUrl": "", "youtubeUrl": "",
            "album": "A Catalog Album" if sid == 42 else None})
        await client.dancesong.create(data={"songId": sid, "danceName": "Rumba", "rating": 8})
        await client.songtag.create(data={"songId": sid, "tagName": "Winter"})
    await run(client, apply=True)
    try:
        yield database
    finally:
        await database.disconnect()


@pytest_asyncio.fixture
async def api(db, monkeypatch):
    mail = {}
    monkeypatch.setattr(auth, "_send", lambda cfg, email, subject, link: mail.__setitem__(email, link))
    app = create_app(Settings(database_url=os.environ["TEST_DATABASE_URL"]), db)
    async with AsyncClient(transport=ASGITransport(app), base_url="https://test") as client:
        client.mail = mail
        yield client


async def account(api, email="one@example.test"):
    credentials = {"email": email, "password": "a-long-test-password"}
    registration = {**credentials, 'termsAccepted': True, 'termsVersion': LEGAL_VERSION, 'privacyNoticeVersion': LEGAL_VERSION}
    assert (await api.post("/api/v1/auth/register", json=registration)).status_code == 202
    token = parse_qs(urlparse(api.mail[email]).query)["token"][0]
    assert (await api.post("/api/v1/auth/verify-email", json={"token": token})).status_code == 200
    login = await api.post("/api/v1/auth/login", json=credentials)
    assert login.status_code == 200, login.text
    data = login.json()
    return {"Authorization": "Bearer " + data["accessToken"]}, data
