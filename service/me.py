import json
import asyncio
from datetime import timedelta
from fastapi import APIRouter, Depends, Query, Request, Path
from prisma.errors import DataError, TransactionError, TransactionNotStartedError
from .auth import required
from .db import lock_user, dirty, invalidate, one
from .domain import utcnow, stamp, song_dto, SONG_INCLUDE, normalize
from .errors import APIError
from .models import (MeDTO, Preferences, Event, EventBatch, EventsDTO, Page,
                     HistoryDTO, Vote, VoteDTO, StatusDTO)

router = APIRouter(prefix="/me", tags=["private"])


def me_dto(row):
    return {**{k: row[k] for k in ["id", "email", "verified", "logging", "recommend", "recordDuration", "language"]},
            "selectedDanceIds": json.loads(row["selectedDances"]), "selectedGenres": json.loads(row["selectedGenres"])}


@router.get("", response_model=MeDTO)
async def me(user=Depends(required)):
    return me_dto(user)


@router.patch("", response_model=MeDTO)
async def preferences(data: Preferences, request: Request, user=Depends(required)):
    values = data.model_dump(exclude_unset=True)
    async with request.app.state.db.transaction() as tx:
        if not await lock_user(tx, user["id"]):
            raise APIError(401, "invalid_auth", "Sign in again.")
        if "selectedDanceIds" in values:
            ids = sorted(set(values.pop("selectedDanceIds")))
            if len(await tx.dance.find_many(where={"id": {"in": ids}}, take=51)) != len(ids):
                raise APIError(400, "invalid_dance", "Choose existing dances.")
            values["selectedDances"] = json.dumps(ids)
        if "selectedGenres" in values:
            values["selectedGenres"] = json.dumps(sorted({normalize(x) for x in values["selectedGenres"]}), ensure_ascii=False)
            if len(values["selectedGenres"]) > 4096:
                raise APIError(400, "preferences_too_large", "Choose a shorter combined genre selection (maximum 4096 characters).")
        await tx.user.update(where={"id": user["id"]}, data=values)
        await invalidate(tx, user["id"], user["username"])
    row = await one(request.app.state.db.client, "SELECT u.*, a.email, a.verified FROM users u JOIN accounts a ON a.userId=u.id WHERE u.id=?", user["id"])
    return me_dto(row)


@router.post("/events", response_model=EventsDTO)
async def events(data: EventBatch | Event, request: Request, user=Depends(required)):
    batch = data.events if isinstance(data, EventBatch) else [data]
    results, changed = [], False
    async with request.app.state.db.transaction() as tx:
        owner = await lock_user(tx, user["id"])
        if not owner:
            raise APIError(401, "invalid_auth", "Sign in again.")
        for event in batch:
            eid, now = str(event.clientEventId), utcnow()
            existing = await tx.songinteraction.find_unique(where={"userId_clientEventId": {"userId": user["id"], "clientEventId": eid}})
            if existing:
                same = existing.songId == event.songId and existing.type == event.type and existing.source == event.source and stamp(existing.occurredAt) == stamp(event.occurredAt)
                status = "duplicate" if same else "conflict"
            elif not owner["logging"]:
                status = "historyDisabled"
            elif event.occurredAt < now - timedelta(days=7) or event.occurredAt > now + timedelta(minutes=5):
                status = "invalidTimestamp"
            elif not await tx.song.find_unique(where={"id": event.songId}):
                status = "songNotFound"
            else:
                await tx.songinteraction.create(data={"userId": user["id"], "songId": event.songId, "type": event.type,
                    "occurredAt": event.occurredAt, "clientEventId": eid, "source": event.source})
                status, changed = "accepted", True
            results.append({"clientEventId": eid, "status": status})
        if changed:
            await dirty(tx, user["id"])
    return {"items": results}


@router.get("/history", response_model=Page[HistoryDTO])
async def history(request: Request, limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100000), user=Depends(required)):
    cutoff = utcnow() - timedelta(days=request.app.state.settings.history_days)
    rows = await request.app.state.db.client.songinteraction.find_many(where={"userId": user["id"], "occurredAt": {"gt": cutoff}},
        order=[{"occurredAt": "desc"}, {"id": "desc"}], take=limit + 1, skip=offset, include={"song": {"include": SONG_INCLUDE}})
    return {"items": [{"id": x.id, "type": x.type, "occurredAt": stamp(x.occurredAt), "source": x.source, "song": song_dto(x.song)} for x in rows[:limit]],
            "limit": limit, "offset": offset, "hasMore": len(rows) > limit}


@router.delete("/history", response_model=StatusDTO)
async def clear_history(request: Request, user=Depends(required)):
    async with request.app.state.db.transaction() as tx:
        if not await lock_user(tx, user["id"]):
            raise APIError(401, "invalid_auth", "Sign in again.")
        await tx.songinteraction.delete_many(where={"userId": user["id"]})
        # Legacy logs are uncertain evidence: retained until clear/delete, never treated as recognition.
        await tx.logentry.delete_many(where={"username": user["username"]})
        await invalidate(tx, user["id"], user["username"])
    return {"status": "historyCleared"}


async def apply_vote(request, user, kind, entity_id, value):
    # Only this idempotent current-vote operation is retried, never auth/mail writes.
    for attempt in range(3):
        try:
            return await _apply_vote_once(request, user, kind, entity_id, value)
        except (DataError, TransactionError) as exc:
            meta = getattr(exc, "meta", None)
            db_code = str(meta.get("code", "")) if isinstance(meta, dict) else ""
            retryable = (isinstance(exc, TransactionError) and not isinstance(exc, TransactionNotStartedError)) or (
                getattr(exc, "code", None) in {"P2034", "P2024", "P1001", "P1017", "P2002"}
                or db_code in {"1205", "1213"})
            if not retryable or attempt == 2:
                raise
            await asyncio.sleep(0.05 * (2 ** attempt))


async def _apply_vote_once(request, user, kind, entity_id, value):
    async with request.app.state.db.transaction(seconds=5, wait_seconds=2) as tx:
        owner = await lock_user(tx, user["id"])
        if not owner:
            raise APIError(401, "invalid_auth", "Sign in again.")
        table, feedback = ("songs", "songfeedback") if kind == "songs" else ("dances", "dancefeedback")
        entity = await one(tx, f"SELECT * FROM {table} WHERE id=? FOR UPDATE", entity_id)
        if not entity:
            raise APIError(404, "entity_not_found", "Song or dance does not exist.")
        model = getattr(tx, feedback)
        field = "songId" if kind == "songs" else "danceName"
        key = entity_id if kind == "songs" else entity["name"]
        unique = {f"username_{field}": {"username": user["username"], field: key}}
        old = await model.find_unique(where=unique)
        old_value = old.value if old else 0
        if value is None:
            if old:
                await model.delete(where=unique)
        elif old:
            await model.update(where=unique, data={"value": value})
        else:
            await model.create(data={"username": user["username"], field: key, "value": value})
        delta = (value or 0) - old_value
        count_delta = int(value is not None) - int(old is not None)
        await tx.execute_raw(f"UPDATE {table} SET avgScore=avgScore+?, votes=votes+? WHERE id=?", delta, count_delta, entity_id)
        if delta or count_delta:
            await dirty(tx, user["id"])
    return {"status": "removed" if value is None else "saved"}


@router.put("/feedback/songs/{entity_id}", response_model=StatusDTO)
async def song_vote(data: Vote, request: Request, entity_id: int = Path(ge=1, le=2147483647), user=Depends(required)):
    return await apply_vote(request, user, "songs", entity_id, data.value)


@router.delete("/feedback/songs/{entity_id}", response_model=StatusDTO)
async def remove_song_vote(request: Request, entity_id: int = Path(ge=1, le=2147483647), user=Depends(required)):
    return await apply_vote(request, user, "songs", entity_id, None)


@router.put("/feedback/dances/{entity_id}", response_model=StatusDTO)
async def dance_vote(data: Vote, request: Request, entity_id: int = Path(ge=1, le=2147483647), user=Depends(required)):
    return await apply_vote(request, user, "dances", entity_id, data.value)


@router.delete("/feedback/dances/{entity_id}", response_model=StatusDTO)
async def remove_dance_vote(request: Request, entity_id: int = Path(ge=1, le=2147483647), user=Depends(required)):
    return await apply_vote(request, user, "dances", entity_id, None)


@router.get("/feedback/{kind}", response_model=Page[VoteDTO])
async def votes(kind: str, request: Request, limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100000), user=Depends(required)):
    if kind not in ("songs", "dances"):
        raise APIError(404, "not_found", "Feedback type does not exist.")
    model = request.app.state.db.client.songfeedback if kind == "songs" else request.app.state.db.client.dancefeedback
    rows = await model.find_many(where={"username": user["username"]}, order={"id": "asc"}, take=limit + 1, skip=offset,
                                 **({"include": {"dance": True}} if kind == "dances" else {}))
    return {"items": [{"entityId": x.songId if kind == "songs" else x.dance.id, "value": x.value} for x in rows[:limit]],
            "limit": limit, "offset": offset, "hasMore": len(rows) > limit}


@router.delete("", response_model=StatusDTO)
async def delete_account(request: Request, user=Depends(required)):
    async with request.app.state.db.transaction(seconds=30) as tx:
        if not await lock_user(tx, user["id"]):
            raise APIError(401, "invalid_auth", "Sign in again.")
        # Stable lock ordering; updates subtract just this account's current votes.
        songs = await tx.songfeedback.find_many(where={"username": user["username"]}, order={"songId": "asc"})
        dances = await tx.dancefeedback.find_many(where={"username": user["username"]}, order={"danceName": "asc"})
        for vote in songs:
            await tx.execute_raw("UPDATE songs SET avgScore=avgScore-?, votes=votes-1 WHERE id=?", vote.value, vote.songId)
        for vote in dances:
            await tx.execute_raw("UPDATE dances SET avgScore=avgScore-?, votes=votes-1 WHERE name=?", vote.value, vote.danceName)
        await tx.songfeedback.delete_many(where={"username": user["username"]})
        await tx.dancefeedback.delete_many(where={"username": user["username"]})
        await tx.dancescore.delete_many(where={"username": user["username"]})
        await tx.logentry.delete_many(where={"username": user["username"]})
        await invalidate(tx, user["id"], user["username"])
        await tx.user.delete(where={"id": user["id"]})
    return {"status": "accountDeleted"}
