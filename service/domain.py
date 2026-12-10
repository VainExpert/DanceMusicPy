"""Shared identity, public metadata and ranking semantics (no external calls)."""
from datetime import datetime, timezone, date, timedelta
import math
import re
import unicodedata
from typing import Any

ALGORITHM = "community-implicit-v1"


def utcnow():
    return datetime.now(timezone.utc)


def normalize(value: str) -> str:
    # Keep punctuation and recording qualifiers; NFKC, Unicode casefold, collapsed whitespace.
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def stamp(value: Any):
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def blank(value):
    return value.strip() or None if isinstance(value, str) else value


def community(score_sum: int, votes: int, prior: float = 10) -> float:
    if not math.isfinite(prior) or prior <= 0 or votes < 0 or abs(score_sum) > votes:
        raise ValueError("Unreconciled feedback or invalid positive prior")
    return 0.5 + 0.5 * score_sum / (votes + prior)


def dance_quality(ratings):
    values = [max(0.0, min(1.0, float(x) / 10.0)) for x in ratings]
    return sum(values) / len(values) if values else 0.0


def implicit_weight(kind: str, age_days: float, click: float = 1, recognized: float = 3):
    return (recognized if kind == "song_recognized" else click) * math.exp(-max(0, age_days) / 30)


def genres(value):
    return {normalize(x) for x in re.split(r"[,/;|]", value or "") if x.strip()}


def range_dto(value):
    nums = [int(x) for x in re.findall(r"\d+", value or "")]
    return {"min": min(nums), "max": max(nums)} if nums else None


def feedback_dto(row):
    total, votes = int(row.avgScore), int(row.votes)
    return {"scoreSum": total, "votes": votes, "average": total / votes if votes else None}


def song_dto(row):
    release = row.release
    precision = row.releasePrecision
    release_date = release.strftime("%Y-%m-%d") if release else None
    if release_date and precision == "year":
        release_date = release_date[:4]
    elif release_date and precision == "month":
        release_date = release_date[:7]
    return {
        "id": row.id, "title": row.title, "artist": {"id": row.artist.id, "name": row.artist.name},
        "album": {"title": row.album} if blank(row.album) else None,
        "releaseDate": release_date, "releaseDatePrecision": precision,
        "genre": blank(row.genre), "imageUrl": blank(row.image),
        "links": {"spotify": blank(row.spotifyUrl), "appleMusic": blank(row.appleMusicUrl), "youtube": blank(row.youtubeUrl)},
        "expertChecked": row.checked, "feedback": feedback_dto(row),
        "dances": [{"danceId": x.dance.id, "name": x.danceName, "rating": x.rating} for x in (row.danceSongs or [])],
        "tags": [{"key": x.tagName, "type": x.tag.type} for x in (row.songTags or [])],
    }


SONG_INCLUDE = {"artist": True, "danceSongs": {"include": {"dance": True}}, "songTags": {"include": {"tag": True}}}


def eligible_where(on: date):
    # checked is expert status, never an enrichment approval gate. Future/blank identities excluded.
    return {"AND": [{"title": {"not": ""}}, {"artist": {"is": {"name": {"not": ""}}}},
                    {"OR": [{"release": None}, {"release": {"lt": datetime(on.year, on.month, on.day, tzinfo=timezone.utc) + timedelta(days=1)}}]}]}
