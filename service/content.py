from datetime import date, datetime
import random
from fastapi import APIRouter, Depends, Query, Request, Path
from helpers.common import BERLIN, is_tag_applicable_for_date
from .auth import current
from .domain import SONG_INCLUDE, song_dto, normalize, range_dto, feedback_dto, eligible_where, stamp
from .errors import APIError
from .models import (Lookup, LookupDTO, Page, SongDTO, ArtistDTO, DanceDTO, TagDTO,
                     ChartsDTO, RecommendationsDTO, SeasonalDTO)

router = APIRouter(tags=["content"], dependencies=[Depends(current)])


def page(items, limit, offset, convert=lambda x: x):
    return {"items": [convert(x) for x in items[:limit]], "limit": limit, "offset": offset, "hasMore": len(items) > limit}


def today():
    return datetime.now(BERLIN).date()


@router.post("/songs/lookup", response_model=LookupDTO)
async def lookup(data: Lookup, request: Request):
    # No trusted provider mapping exists yet. Supplied IDs are hints only, never identity authority.
    rows = await request.app.state.db.client.song.find_many(
        where={"lookupKey": normalize(data.title), "artist": {"is": {"lookupKey": normalize(data.artist)}}},
        include=SONG_INCLUDE, order={"id": "asc"}, take=11)
    # Legacy databases may use accent-insensitive collations. Never let those widen identity.
    rows = [x for x in rows if normalize(x.title) == normalize(data.title) and normalize(x.artist.name) == normalize(data.artist)]
    exact = [x for x in rows if x.title == data.title and x.artist.name == data.artist]
    candidates = exact if exact else rows
    if not candidates:
        raise APIError(404, "song_not_found", "This song is not yet in the dance database.")
    if len(candidates) > 1:
        raise APIError(409, "ambiguous_song", "Choose the recording you recognized.",
            {"candidates": [song_dto(x) for x in candidates[:10]], "hasMore": len(candidates) > 10})
    return {"match": {"type": "exact" if exact else "normalized", "matchedBy": "artistTitle"}, "song": song_dto(candidates[0])}


async def catalog_filter(db, dance_id=None, tag=None, on=None):
    where = eligible_where(on or today())
    if dance_id is not None:
        dance = await db.dance.find_unique(where={"id": dance_id})
        if not dance:
            raise APIError(404, "dance_not_found", "Dance does not exist.")
        where["danceSongs"] = {"some": {"danceName": dance.name}}
    if tag:
        if not await db.tag.find_unique(where={"tag": tag}):
            raise APIError(404, "tag_not_found", "Tag does not exist.")
        where["songTags"] = {"some": {"tagName": tag}}
    return where


async def sample(db, limit, where):
    # Uniform distinct row offsets. Only count + <=limit indexed/filtered queries, no catalog materialization.
    count = await db.song.count(where=where)
    offsets = random.SystemRandom().sample(range(count), min(count, limit))
    ids = []
    for offset in offsets:
        result = await db.song.find_many(where=where, skip=offset, take=1, order={"id": "asc"})
        if result and result[0].id not in ids:
            ids.append(result[0].id)
    if not ids:
        return []
    # Batch-load relationships once, rather than one artist/dance/tag query set per sample.
    rows = await db.song.find_many(where={"AND": [where, {"id": {"in": ids}}]}, include=SONG_INCLUDE)
    by_id = {x.id: x for x in rows}
    return [by_id[sid] for sid in ids if sid in by_id]


@router.get("/songs/random", response_model=Page[SongDTO])
async def random_songs(request: Request, limit: int = Query(10, ge=1, le=50), danceId: int | None = Query(None, ge=1, le=2147483647), tag: str | None = Query(None, min_length=1, max_length=191)):
    db = request.app.state.db.client
    rows = await sample(db, limit, await catalog_filter(db, danceId, tag))
    return page(rows, limit, 0, song_dto)


@router.get("/songs/{song_id}", response_model=SongDTO)
async def song(request: Request, song_id: int = Path(ge=1, le=2147483647)):
    row = await request.app.state.db.client.song.find_unique(where={"id": song_id}, include=SONG_INCLUDE)
    if not row:
        raise APIError(404, "song_not_found", "Song does not exist.")
    return song_dto(row)


@router.get("/songs", response_model=Page[SongDTO])
async def songs(request: Request, limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100000),
                artistId: int | None = Query(None, ge=1, le=2147483647), danceId: int | None = Query(None, ge=1, le=2147483647), tag: str | None = Query(None, min_length=1, max_length=191), q: str | None = Query(None, max_length=191), on: date | None = Query(None, alias="date", ge=date(1900,1,1), le=date(2200,12,31))):
    db = request.app.state.db.client
    where = await catalog_filter(db, danceId, tag, on)
    if artistId:
        where["artistId"] = artistId
    if q:
        where["lookupKey"] = {"contains": normalize(q)}
    return page(await db.song.find_many(where=where, order={"id": "asc"}, take=limit + 1, skip=offset, include=SONG_INCLUDE), limit, offset, song_dto)


@router.get("/artists", response_model=Page[ArtistDTO])
async def artists(request: Request, limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100000)):
    rows = await request.app.state.db.client.artist.find_many(order={"id": "asc"}, take=limit+1, skip=offset)
    return page(rows, limit, offset, lambda x: {"id": x.id, "name": x.name})


@router.get("/dances", response_model=Page[DanceDTO])
async def dances(request: Request, limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100000)):
    rows = await request.app.state.db.client.dance.find_many(order={"id": "asc"}, take=limit+1, skip=offset)
    return page(rows, limit, offset, lambda x: {"id": x.id, "name": x.name, "type": x.type, "meter": x.meter,
        "bpm": range_dto(x.bpm), "mpm": range_dto(x.mpm), "feedback": feedback_dto(x)})


async def generation(db, kind, period, scope):
    row = await db.generation.find_unique(where={"kind_period_scopeKey": {"kind": kind, "period": period, "scopeKey": scope}})
    return {"generatedAt": stamp(row.generatedAt), "algorithmVersion": row.algorithmVersion, "sourceCutoff": stamp(row.sourceCutoff)} if row else None


@router.get("/charts", response_model=ChartsDTO)
async def charts(request: Request, year: int | None = Query(None, ge=1900, le=2200), month: int | None = Query(None, ge=1, le=12),
                 limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100000)):
    if (year is None) != (month is None):
        raise APIError(400, "invalid_period", "Supply year and month together.")
    db = request.app.state.db.client
    if year is None:
        last = await db.chart.find_first(order=[{"year": "desc"}, {"month": "desc"}])
        if last:
            year, month = last.year, last.month
    rows = await db.chart.find_many(where={"year": year, "month": month}, order=[{"placement": "asc"}, {"id": "asc"}],
        take=limit+1, skip=offset, include={"song": {"include": SONG_INCLUDE}}) if year else []
    return {**page(rows, limit, offset, lambda x: {"placement": x.placement, "previous": x.previous, "song": song_dto(x.song)}),
        "year": year, "month": month, "generation": await generation(db, "charts", f"{year}-{month:02d}", "global") if year else None}


@router.get("/recommendations/global", response_model=RecommendationsDTO)
async def global_recommendations(request: Request, year: int | None = Query(None, ge=1900, le=2200), week: int | None = Query(None, ge=1, le=53),
                                 limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100000)):
    if (year is None) != (week is None):
        raise APIError(400, "invalid_period", "Supply ISO year and week together.")
    if year is not None:
        try:
            date.fromisocalendar(year, week, 1)
        except ValueError:
            raise APIError(400, "invalid_period", "Invalid ISO week.") from None
    db = request.app.state.db.client
    if year is None:
        last = await db.recommendation.find_first(where={"scopeKey": "global", "username": None}, order=[{"year": "desc"}, {"week": "desc"}])
        if last:
            year, week = last.year, last.week
    rows = await db.recommendation.find_many(where={"year": year, "week": week, "scopeKey": "global", "username": None},
        order=[{"position": "asc"}, {"id": "asc"}], take=limit+1, skip=offset, include={"song": {"include": SONG_INCLUDE}}) if year else []
    return {**page(rows, limit, offset, lambda x: {"song": song_dto(x.song), "category": x.categoryT or x.categoryD}),
            "source": "global", "year": year, "week": week,
            "generation": await generation(db, "weekly", f"{year}-W{week:02d}", "global") if year else None}


@router.get("/recommendations", response_model=RecommendationsDTO)
async def recommendations(request: Request, limit: int = Query(10, ge=1, le=50), user=Depends(current)):
    db, now = request.app.state.db.client, today()
    year, week, _ = now.isocalendar()
    where = eligible_where(now)
    source = "guestRandom" if user is None else "nonPersonalRandom"
    if user:
        # Apply explicit negatives in SQL even before dirty-profile regeneration finishes.
        where["feedbacks"] = {"none": {"username": user["username"], "value": -1}}
    if user and user["recommend"]:
        scope = f"user:{user['id']}"
        rows = await db.recommendation.find_many(where={"year": year, "week": week, "scopeKey": scope, "song": {"is": where}},
            order=[{"position": "asc"}, {"id": "asc"}], take=limit+1, include={"song": {"include": SONG_INCLUDE}})
        if rows:
            return {**page(rows, limit, 0, lambda x: {"song": song_dto(x.song), "category": x.categoryT or x.categoryD}),
                    "source": "personal", "year": year, "week": week, "generation": await generation(db, "weekly", f"{year}-W{week:02d}", scope), "profileDirty": bool(user["profileDirty"])}
        source = "coldStartRandom"
    rows = await sample(db, limit, where)
    return {**page(rows, limit, 0, lambda x: {"song": song_dto(x)}), "source": source,
            "year": year, "week": week, "generation": None, "profileDirty": bool(user["profileDirty"]) if user else None}


@router.get("/tags", response_model=Page[TagDTO])
async def tags(request: Request, type: str | None = Query(None, max_length=32), limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100000)):
    rows = await request.app.state.db.client.tag.find_many(where={"type": type} if type else {}, order={"id": "asc"}, take=limit+1, skip=offset)
    return page(rows, limit, offset, lambda x: {"key": x.tag, "type": x.type, "season": x.season, "applicable": is_tag_applicable_for_date(x.season, today())})


@router.get("/selections/seasonal", response_model=SeasonalDTO)
async def seasonal(request: Request, date: date | None = Query(None, ge=date(1900,1,1), le=date(2200,12,31)), tag: str | None = Query(None, min_length=1, max_length=191),
                   limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100000), songsLimit: int = Query(10, ge=1, le=50)):
    on, db = date or today(), request.app.state.db.client
    if tag:
        row = await db.tag.find_unique(where={"tag": tag})
        if not row or row.type.lower() != "seasonal":
            raise APIError(404, "tag_not_found", "Seasonal tag does not exist.")
        applicable = [row]
    else:
        # Reference definitions are paged; all applicable categories can be obtained, including >200.
        applicable, cursor = [], 0
        while True:
            rows = await db.tag.find_many(where={"type": "Seasonal", "id": {"gt": cursor}}, order={"id": "asc"}, take=200)
            applicable.extend(x for x in rows if is_tag_applicable_for_date(x.season, on))
            if len(applicable) > offset + limit or len(rows) < 200:
                break
            cursor = rows[-1].id
    items = []
    for x in applicable[offset:offset+limit]:
        where = await catalog_filter(db, tag=x.tag, on=on)
        songs = await db.song.find_many(where=where, order={"id": "asc"}, take=songsLimit+1, include=SONG_INCLUDE)
        items.append({"key": x.tag, "label": x.tag, "season": x.season, "applicable": is_tag_applicable_for_date(x.season, on),
                      "songs": page(songs, songsLimit, 0, song_dto)})
    return {"date": on, "items": items, "limit": limit, "offset": offset, "hasMore": len(applicable) > offset + limit}
