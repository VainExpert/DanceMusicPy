import asyncio
from datetime import date, timedelta
from urllib.parse import urlparse, parse_qs
from uuid import uuid4
import pytest
from conftest import account
from helpers.common import YearMonth
from helpers.generate_monthly_charts import generate as charts
from helpers.generate_weekly_recommendations import generate as global_recs
from helpers.generate_user_weekly_recommendations import generate_user
from helpers.ranking import profile, similarity
from service.domain import utcnow, SONG_INCLUDE


async def test_lookup_guest_identity_and_recording_boundaries(api, db):
    r = await api.post("/api/v1/songs/lookup", json={"artist": "  BEYONCE\u0301 / ac.dc ", "title": "a   song (LIVE)"})
    assert r.status_code == 200, r.text
    data = r.json()
    assert data["match"]["type"] == "normalized"
    song = data["song"]
    assert song["id"] == 42 and song["album"]["title"] == "A Catalog Album"
    assert song["dances"] == [{"danceId": 3, "name": "Rumba", "rating": 8}]
    assert song["links"]["youtube"] is None and song["imageUrl"] is None
    assert song["expertChecked"] is False
    assert (await db.client.songinteraction.count()) == 0 and (await db.client.user.count()) == 0
    assert (await api.post("/api/v1/songs/lookup", json={"artist": "Beyoncé / AC.DC", "title": "A Song (Remix)"})).status_code == 404
    assert (await api.post("/api/v1/songs/lookup", json={"artist": "Beyonce / AC.DC", "title": "A Song (Live)"})).status_code == 404
    await db.client.song.create(data={"title": "A Song (Live)", "lookupKey": "a song (live)", "artistId": 7, "checked": True, "image": "", "spotifyUrl": "", "appleMusicUrl": "", "youtubeUrl": ""})
    ambiguous = await api.post("/api/v1/songs/lookup", json={"artist": "Beyoncé / AC.DC", "title": "A Song (Live)"})
    assert ambiguous.status_code == 409 and len(ambiguous.json()["error"]["details"]["candidates"]) == 2
    assert (await api.get("/api/v1/songs/42")).json()["id"] == 42


async def test_guest_random_seasonal_periods_and_invalid_auth(api, db):
    songs = (await api.get("/api/v1/songs/random?limit=50&danceId=3&tag=Winter")).json()["items"]
    assert len(songs) == len({x["id"] for x in songs}) == 4
    assert (await api.get("/api/v1/recommendations")).json()["source"] == "guestRandom"
    assert (await api.get("/api/v1/recommendations", headers={"Authorization": "Bearer " + "x"*64})).status_code == 401
    assert (await api.get("/api/v1/songs?limit=201")).status_code == 422
    assert (await api.get("/api/v1/songs/random?tag=missing")).status_code == 404
    assert len((await api.get("/api/v1/selections/seasonal?date=2027-01-01")).json()["items"]) == 1
    assert (await api.get("/api/v1/selections/seasonal?date=2027-06-01")).json()["items"] == []
    assert (await api.get("/api/v1/charts?year=2020&month=1")).json()["items"] == []
    assert (await api.get("/api/v1/recommendations/global?year=2021&week=53")).status_code == 400
    assert (await api.get("/user/known_legacy_name")).status_code == 404
    assert (await api.post("/api/v1/songs/lookup", content=b"x"*70000, headers={"Content-Type": "application/json"})).status_code == 413
    # A legacy writer's default scope must never expose a username-owned publication.
    await db.client.user.create(data={"username": "legacy_private"})
    await db.client.recommendation.create(data={"year": 2026, "week": 53, "username": "legacy_private", "songId": 42})
    public = (await api.get('/api/v1/recommendations/global')).json()
    assert public['items'] == [] and public['year'] is None


async def test_accounts_refresh_replay_reset_and_ownership(api, db):
    headers, session = await account(api)
    credentials = {"email": "one@example.test", "password": "a-long-test-password"}
    second = (await api.post("/api/v1/auth/login", json=credentials)).json()
    h2 = {"Authorization": "Bearer " + second["accessToken"]}
    assert (await api.patch("/api/v1/me", headers=headers, json={"selectedDanceIds": [3], "selectedGenres": ["Pop"]})).status_code == 200
    assert (await api.get("/api/v1/me", headers=h2)).json()["selectedDanceIds"] == [3]
    rotated = await api.post("/api/v1/auth/refresh", json={"refreshToken": session["refreshToken"]})
    assert rotated.status_code == 200
    assert (await api.get("/api/v1/me", headers=headers)).status_code == 401
    assert (await api.post("/api/v1/auth/refresh", json={"refreshToken": session["refreshToken"]})).status_code == 401
    assert (await api.get("/api/v1/me", headers={"Authorization": "Bearer " + rotated.json()["accessToken"]})).status_code == 401
    assert (await api.get("/api/v1/me", headers=h2)).status_code == 200
    await api.post("/api/v1/auth/password/forgot", json={"email": credentials["email"]})
    reset = parse_qs(urlparse(api.mail[credentials["email"]]).query)["token"][0]
    assert (await api.post("/api/v1/auth/password/reset", json={"token": reset, "password": "the-new-long-password"})).status_code == 200
    assert (await api.post("/api/v1/auth/password/reset", json={"token": reset, "password": "the-new-long-password"})).status_code == 400
    assert (await api.get("/api/v1/me", headers=h2)).status_code == 401
    hashes = await db.client.refreshtoken.find_many()
    assert all(x.hash != session["refreshToken"] for x in hashes)


async def test_feedback_concurrency_removal_and_deletion(api, db):
    one, _ = await account(api)
    # Avoid rate limiting auth fixtures by using only the necessary two accounts.
    two, _ = await account(api, "two@example.test")
    path = "/api/v1/me/feedback/songs/42"
    for _ in range(12):
        replies = await asyncio.gather(*[api.put(path, json={"value": 1}, headers=one) for _ in range(8)])
        assert all(x.status_code == 200 for x in replies), [x.text for x in replies]
    await api.put(path, json={"value": -1}, headers=two)
    song = await db.client.song.find_unique(where={"id": 42})
    assert (song.avgScore, song.votes) == (0, 2)
    await api.put(path, json={"value": -1}, headers=one)
    await api.delete(path, headers=two)
    song = await db.client.song.find_unique(where={"id": 42})
    assert (song.avgScore, song.votes) == (-1, 1)
    assert (await api.get("/api/v1/me/feedback/songs", headers=two)).json()["items"] == []
    await charts(db.client, YearMonth(2026, 10))
    assert (await api.delete("/api/v1/me", headers=one)).status_code == 200
    song = await db.client.song.find_unique(where={"id": 42})
    assert (song.avgScore, song.votes) == (0, 0) and await db.client.chart.count() > 0


async def test_both_signals_preferences_dislike_optouts_and_clear(api, db):
    headers, _ = await account(api)
    await api.patch("/api/v1/me", json={"logging": True}, headers=headers)
    me = (await api.get("/api/v1/me", headers=headers)).json()
    user = await db.client.user.find_unique(where={"id": me["id"]})
    initial = await profile(db.client, user, utcnow())
    assert not initial["active"]
    for kind in ("song_click", "song_recognized"):
        event = {"clientEventId": str(uuid4()), "songId": 42, "type": kind, "source": "test", "occurredAt": utcnow().isoformat()}
        assert (await api.post("/api/v1/me/events", headers=headers, json=event)).json()["items"][0]["status"] == "accepted"
        assert (await api.post("/api/v1/me/events", headers=headers, json=event)).json()["items"][0]["status"] == "duplicate"
        updated = await profile(db.client, user, utcnow())
        assert updated["artist"][7] > initial["artist"][7]
        initial = updated
    from service.content import today
    await generate_user(db.client, user.id, today(), force=True)
    assert (await api.get("/api/v1/recommendations", headers=headers)).json()["source"] == "personal"
    await generate_user(db.client, user.id, date(2026, 12, 31), force=True)
    count = await db.client.recommendation.count()
    await generate_user(db.client, user.id, date(2026, 12, 31), force=True)
    assert await db.client.recommendation.count() == count
    await api.put("/api/v1/me/feedback/songs/42", headers=headers, json={"value": -1})
    assert all(x["song"]["id"] != 42 for x in (await api.get("/api/v1/recommendations", headers=headers)).json()["items"])
    await api.patch("/api/v1/me", headers=headers, json={"logging": False, "recommend": False})
    event = {"clientEventId": str(uuid4()), "songId": 42, "type": "song_click", "source": "test", "occurredAt": utcnow().isoformat()}
    assert (await api.post("/api/v1/me/events", headers=headers, json=event)).json()["items"][0]["status"] == "historyDisabled"
    assert (await db.client.songinteraction.count()) == 2
    assert (await api.get("/api/v1/recommendations", headers=headers)).json()["source"] == "nonPersonalRandom"
    await api.delete("/api/v1/me/history", headers=headers)
    assert await db.client.songinteraction.count() == 0 and await db.client.recommendation.count() == 0


async def test_atomic_publication_rerun_and_failure(api, db, monkeypatch):
    await global_recs(db.client, date(2026, 12, 31))
    n = await db.client.recommendation.count()
    await global_recs(db.client, date(2026, 12, 31), force=True)
    assert await db.client.recommendation.count() == n
    await charts(db.client, YearMonth(2026, 10))
    original = [x.songId for x in await db.client.chart.find_many(order={"placement": "asc"})]
    from helpers import generate_monthly_charts
    async def fail(*args, **kwargs):
        raise RuntimeError("Injected crash after row replacement")
    monkeypatch.setattr(generate_monthly_charts, "metadata", fail)
    with pytest.raises(RuntimeError):
        await charts(db.client, YearMonth(2026, 10), force=True)
    assert [x.songId for x in await db.client.chart.find_many(order={"placement": "asc"})] == original


async def test_overlapping_publications_lock_through_commit(db):
    from helpers.publication import locked
    async with locked(db.client, "test:overlap") as tx:
        with pytest.raises(RuntimeError, match="already running"):
            async with locked(db.client, "test:overlap"):
                pytest.fail("Two transactions acquired the same scope")
    async with locked(db.client, "test:overlap"):
        pass


async def test_dirty_refresh_handles_cold_start_and_new_iso_period(api, db):
    from helpers.generate_user_weekly_recommendations import run
    headers, _ = await account(api)
    owner = (await api.get("/api/v1/me", headers=headers)).json()
    await run(db.client, date(2026,12,31), all_users=True, dirty_only=True)
    user = await db.client.user.find_unique(where={"id": owner["id"]})
    assert not user.profileDirty
    assert await db.client.generation.count(where={"scopeKey": f"user:{user.id}", "period": "2026-W53"}) == 1
    await run(db.client, date(2027,1,4), all_users=True, dirty_only=True)
    assert await db.client.generation.count(where={"scopeKey": f"user:{user.id}", "period": "2027-W01"}) == 1


async def test_auth_rate_limit_is_bounded_and_supplies_retry_after(api):
    for _ in range(10):
        assert (await api.post('/api/v1/auth/login', json={})).status_code == 422
    result = await api.post('/api/v1/auth/login', json={})
    assert result.status_code == 429 and int(result.headers['Retry-After']) > 0
    assert result.json()['error']['code'] == 'rate_limited'


async def test_community_dance_votes_affect_quality_and_preferences(api, db):
    from helpers.ranking import base_score
    from service.domain import SONG_INCLUDE
    headers, _ = await account(api)
    before = base_score(await db.client.song.find_unique(where={"id": 42}, include=SONG_INCLUDE))
    assert (await api.put('/api/v1/me/feedback/dances/3', headers=headers, json={'value': -1})).status_code == 200
    after = base_score(await db.client.song.find_unique(where={"id": 42}, include=SONG_INCLUDE))
    assert after < before
    assert (await api.delete('/api/v1/me/feedback/dances/3', headers=headers)).status_code == 200
    restored = base_score(await db.client.song.find_unique(where={"id": 42}, include=SONG_INCLUDE))
    assert restored == before


async def test_seasonal_catalog_pagination_keeps_selected_date_and_tag(api, db):
    from datetime import datetime, timezone
    await db.client.song.update(where={"id": 44}, data={"release": datetime(2021,1,1,tzinfo=timezone.utc)})
    page = (await api.get('/api/v1/songs?tag=Winter&date=2020-12-01&limit=2')).json()
    assert page['hasMore'] and len(page['items']) == 2
    following = (await api.get('/api/v1/songs?tag=Winter&date=2020-12-01&limit=2&offset=2')).json()
    ids = {x['id'] for x in page['items'] + following['items']}
    assert ids == {42,43,45}
    assert all('Winter' in [t['key'] for t in x['tags']] for x in page['items'])


async def test_feedback_retry_after_uncertain_commit_does_not_double_count(api, db, monkeypatch):
    from service import me
    from prisma.errors import TransactionExpiredError
    headers, _ = await account(api)
    original = me._apply_vote_once
    calls = 0
    async def uncertain(*args, **kwargs):
        nonlocal calls
        calls += 1
        result = await original(*args, **kwargs)
        if calls == 1:
            raise TransactionExpiredError("Fixture: response lost after commit")
        return result
    monkeypatch.setattr(me, '_apply_vote_once', uncertain)
    result = await api.put('/api/v1/me/feedback/songs/42', headers=headers, json={'value': 1})
    assert result.status_code == 200 and calls == 2
    song = await db.client.song.find_unique(where={'id': 42})
    assert (song.avgScore, song.votes) == (1,1)
    assert await db.client.songfeedback.count() == 1


async def test_database_input_bounds_fail_before_query_or_storage(api):
    headers, _ = await account(api)
    assert (await api.get('/api/v1/songs/99999999999999999')).status_code == 422
    assert (await api.get('/api/v1/songs?artistId=99999999999999999')).status_code == 422
    assert (await api.get('/api/v1/selections/seasonal?date=9999-12-31')).status_code == 422
    assert (await api.patch('/api/v1/me', headers=headers, json={'selectedDanceIds': [99999999999999999]})).status_code == 422
    oversized = [str(i).zfill(2)+'x'*78 for i in range(50)]
    assert (await api.patch('/api/v1/me', headers=headers, json={'selectedGenres': oversized})).status_code == 400
    assert (await api.get('/api/v1/me', headers=headers)).json()['selectedGenres'] == []


async def test_concurrent_refresh_cannot_rotate_the_same_token_twice(api):
    _, session = await account(api)
    results = await asyncio.gather(*[api.post('/api/v1/auth/refresh', json={'refreshToken': session['refreshToken']}) for _ in range(2)])
    assert sorted(x.status_code for x in results) == [200,401]
    rotated = next(x.json() for x in results if x.status_code == 200)
    # The replay revokes this device, including the just-issued access token.
    assert (await api.get('/api/v1/me', headers={'Authorization': 'Bearer '+rotated['accessToken']})).status_code == 401
