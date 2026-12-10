"""Bounded candidate/profile helpers shared by the existing generation commands."""
from collections import Counter
from datetime import timedelta
import heapq
import json
import os
from service.domain import community, dance_quality, genres, implicit_weight, eligible_where, utcnow, SONG_INCLUDE
from service.config import Settings


async def song_batches(db, on, extra=None):
    cursor = 0
    while True:
        where = eligible_where(on)
        if extra:
            where = {"AND": [where, extra]}
        where["id"] = {"gt": cursor}
        rows = await db.song.find_many(where=where, take=500, order={"id": "asc"}, include=SONG_INCLUDE)
        if not rows:
            break
        yield rows
        cursor = rows[-1].id


def base_score(song, prior=None):
    prior = float(os.getenv("COMMUNITY_PRIOR_VOTES", "10")) if prior is None else prior
    links = song.danceSongs or []
    dance_community = [community(x.dance.avgScore, x.dance.votes, prior) for x in links]
    return (0.6 * community(song.avgScore, song.votes, prior)
            + 0.3 * dance_quality(x.rating for x in links)
            + 0.1 * (sum(dance_community) / len(dance_community) if dance_community else 0.5))


def keep_top(heap, score, song, capacity):
    # Lower catalog ID wins exact ties. Heap retains only bounded candidates.
    entry = (score, -song.id, song.id, song.artistId)
    if len(heap) < capacity:
        heapq.heappush(heap, entry)
    elif entry > heap[0]:
        heapq.heapreplace(heap, entry)


def diversify(heap, limit):
    ordered, selected, deferred, artists = sorted(heap, reverse=True), [], [], Counter()
    for entry in ordered:
        if artists[entry[3]] < 2:
            selected.append(entry[2])
            artists[entry[3]] += 1
        else:
            deferred.append(entry[2])
        if len(selected) == limit:
            return selected
    return (selected + deferred)[:limit]


async def profile(db, user, cutoff):
    p = {"artist": Counter(), "genre": Counter(), "dance": Counter(), "badGenre": set(), "badArtist": set(), "badDance": set(), "active": False}
    selected = json.loads(user.selectedDances)
    dances = await db.dance.find_many(where={"id": {"in": selected}}, take=50)
    p["dance"].update({x.name: 4 for x in dances})
    p["genre"].update({x: 4 for x in json.loads(user.selectedGenres)})
    dance_fb = await db.dancefeedback.find_many(where={"username": user.username}, take=5000, order={"id": "desc"})
    for row in dance_fb:
        if row.value > 0:
            p["dance"][row.danceName] += 4
        else:
            p["badDance"].add(row.danceName)
    song_fb = await db.songfeedback.find_many(where={"username": user.username}, include={"song": {"include": SONG_INCLUDE}}, take=5000, order={"updatedAt": "desc"})
    def learn(song, weight):
        p["artist"][song.artistId] += weight
        p["genre"].update({g: weight for g in genres(song.genre)})
        p["dance"].update({d.danceName: weight for d in song.danceSongs or []})
    for row in song_fb:
        if row.value > 0:
            learn(row.song, 5)
        else:
            p["badGenre"].update(genres(row.song.genre))
            p["badArtist"].add(row.song.artistId)
    if user.logging:
        window = min(int(os.getenv("IMPLICIT_WINDOW_DAYS", "90")), Settings.from_env().history_days)
        rows = await db.query_raw(
            "SELECT songId,type,MAX(occurredAt) AS lastAt,LEAST(COUNT(*),3) AS hits FROM song_interactions "
            "WHERE userId=? AND occurredAt>=? AND occurredAt<=? GROUP BY songId,type,DATE(occurredAt) "
            "ORDER BY lastAt DESC LIMIT 5000", user.id, cutoff-timedelta(days=window), cutoff)
        weights = Counter()
        from datetime import datetime, timezone
        for r in rows:
            last = r["lastAt"]
            if isinstance(last, str):
                last = datetime.fromisoformat(last.replace("Z", "+00:00"))
            last = last.replace(tzinfo=last.tzinfo or timezone.utc)
            weights[r["songId"]] += min(3, int(r["hits"])) * implicit_weight(r["type"], (cutoff-last).total_seconds()/86400,
                float(os.getenv("CLICK_WEIGHT", "1")), float(os.getenv("RECOGNIZED_WEIGHT", "3")))
        ids = list(weights)
        for start in range(0, len(ids), 500):
            songs = await db.song.find_many(where={"id": {"in": ids[start:start+500]}}, include=SONG_INCLUDE)
            for song in songs:
                learn(song, min(6, weights[song.id]))
    p["active"] = bool(p["artist"] or p["genre"] or p["dance"] or song_fb or dance_fb)
    return p


def similarity(song, p):
    gs, ds = genres(song.genre), {x.danceName for x in song.danceSongs or []}
    # Explicit negatives suppress conflicting implicit signals in that dimension.
    artist = 0 if song.artistId in p["badArtist"] else min(6, p["artist"][song.artistId])
    genre = sum(min(6, p["genre"][g]) for g in gs if g not in p["badGenre"])
    dance = sum(min(6, p["dance"][d]) for d in ds if d not in p["badDance"])
    penalty = 3*len(gs & p["badGenre"]) + 3*len(ds & p["badDance"]) + (3 if song.artistId in p["badArtist"] else 0)
    return 0.12*artist + 0.08*genre + 0.08*dance - penalty


async def choose(db, on, limit, extra=None, personal=None, excluded=()):
    heap, excluded = [], set(excluded)
    async for songs in song_batches(db, on, extra):
        for song in songs:
            if song.id in excluded:
                continue
            score = base_score(song) + (similarity(song, personal) if personal else 0)
            keep_top(heap, score, song, max(limit*10, 100))
    return diversify(heap, limit)
