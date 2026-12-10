from datetime import datetime, date
from typing import Literal, Any, Generic, TypeVar, Annotated
from uuid import UUID
from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator, model_validator

CatalogId = Annotated[int, Field(ge=1, le=2147483647)]


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class ArtistDTO(Model):
    id: int
    name: str


class AlbumDTO(Model):
    title: str


class FeedbackDTO(Model):
    scoreSum: int
    votes: int
    average: float | None


class LinksDTO(Model):
    spotify: str | None
    appleMusic: str | None
    youtube: str | None


class SongDanceDTO(Model):
    danceId: int
    name: str
    rating: int


class TagDTO(Model):
    key: str
    type: str
    season: str | None = None
    applicable: bool | None = None


class SongDTO(Model):
    id: int
    title: str
    artist: ArtistDTO
    album: AlbumDTO | None
    releaseDate: str | None
    releaseDatePrecision: Literal["year", "month", "day"] | None
    genre: str | None
    imageUrl: str | None
    links: LinksDTO
    expertChecked: bool
    feedback: FeedbackDTO
    dances: list[SongDanceDTO]
    tags: list[TagDTO]


T = TypeVar("T")
class Page(Model, Generic[T]):
    items: list[T]
    limit: int
    offset: int
    hasMore: bool


class RangeDTO(Model):
    min: int
    max: int


class DanceDTO(Model):
    id: int
    name: str
    type: str
    meter: str
    bpm: RangeDTO | None
    mpm: RangeDTO | None
    feedback: FeedbackDTO


class Lookup(Model):
    artist: str = Field(min_length=1, max_length=191)
    title: str = Field(min_length=1, max_length=191)
    providerIds: dict[Literal["shazam", "isrc"], str | None] = Field(default_factory=dict, max_length=2)
    albumHint: str | None = Field(default=None, max_length=191)

    @field_validator("providerIds")
    @classmethod
    def bounded_ids(cls, v):
        if any(x is not None and not 1 <= len(x) <= 128 for x in v.values()):
            raise ValueError("Provider ID must be 1..128 characters")
        return v


class MatchDTO(Model):
    type: Literal["exact", "normalized"]
    matchedBy: Literal["artistTitle"]


class LookupDTO(Model):
    match: MatchDTO
    song: SongDTO


class Identity(Model):
    email: str = Field(min_length=3, max_length=191)

    @field_validator("email")
    @classmethod
    def email_identity(cls, v):
        import re
        v = v.casefold()
        if not v.isascii() or not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", v):
            raise ValueError("Enter a valid email address")
        return v


class Credentials(Identity):
    password: str = Field(min_length=12, max_length=128)


class Registration(Credentials):
    termsAccepted: StrictBool
    termsVersion: str = Field(min_length=1, max_length=32)
    privacyNoticeVersion: str = Field(min_length=1, max_length=32)


class Token(Model):
    token: str = Field(min_length=32, max_length=256)


class Refresh(Model):
    refreshToken: str = Field(min_length=32, max_length=256)


class Reset(Token):
    password: str = Field(min_length=12, max_length=128)


class SessionDTO(Model):
    accessToken: str
    refreshToken: str
    expiresIn: int
    tokenType: Literal["Bearer"] = "Bearer"


class StatusDTO(Model):
    status: str


class ProviderTokenDTO(Model):
    developerToken: str
    expiresAt: int


class ErrorDetail(Model):
    code: str
    message: str
    requestId: str
    details: Any | None = None


class ErrorDTO(Model):
    error: ErrorDetail


class Preferences(Model):
    logging: bool | None = None
    recommend: bool | None = None
    language: Literal["de", "en"] | None = None
    recordDuration: int | None = Field(default=None, ge=3, le=30)
    selectedDanceIds: list[CatalogId] | None = Field(default=None, max_length=50)
    selectedGenres: list[str] | None = Field(default=None, max_length=50)

    @field_validator("selectedGenres")
    @classmethod
    def bounded_genres(cls, v):
        if v is not None and any(not x.strip() or len(x) > 80 for x in v):
            raise ValueError("Genre must be 1..80 characters")
        return v

    @model_validator(mode="after")
    def no_null(self):
        if any(getattr(self, name) is None for name in self.model_fields_set):
            raise ValueError("Omit unchanged settings instead of sending null")
        return self


class MeDTO(Model):
    id: int
    email: str
    verified: bool
    logging: bool
    recommend: bool
    language: str
    recordDuration: int
    selectedDanceIds: list[int]
    selectedGenres: list[str]


class Event(Model):
    clientEventId: UUID
    songId: CatalogId
    type: Literal["song_click", "song_recognized"]
    occurredAt: datetime
    source: str = Field(min_length=1, max_length=64, pattern=r"^[a-zA-Z0-9_:/.-]+$")

    @field_validator("occurredAt")
    @classmethod
    def timezone_required(cls, v):
        if v.tzinfo is None:
            raise ValueError("UTC offset required")
        # MySQL DateTime(3) persists milliseconds; canonicalize before UUID retry comparisons.
        return v.replace(microsecond=(v.microsecond // 1000) * 1000)


class EventBatch(Model):
    events: list[Event] = Field(min_length=1, max_length=50)


class EventResult(Model):
    clientEventId: UUID
    status: Literal["accepted", "duplicate", "historyDisabled", "songNotFound", "invalidTimestamp", "conflict"]


class EventsDTO(Model):
    items: list[EventResult]


class HistoryDTO(Model):
    id: int
    type: str
    occurredAt: str
    source: str
    song: SongDTO


class Vote(Model):
    value: Literal[-1, 1]


class VoteDTO(Model):
    entityId: int
    value: Literal[-1, 1]


class GenerationDTO(Model):
    generatedAt: str | None = None
    algorithmVersion: str | None = None
    sourceCutoff: str | None = None


class ChartItem(Model):
    placement: int
    previous: int | None
    song: SongDTO


class ChartsDTO(Page[ChartItem]):
    year: int | None
    month: int | None
    generation: GenerationDTO | None


class RecommendationItem(Model):
    song: SongDTO
    category: str | None = None


class RecommendationsDTO(Page[RecommendationItem]):
    source: Literal["personal", "guestRandom", "nonPersonalRandom", "coldStartRandom", "global"]
    year: int | None = None
    week: int | None = None
    generation: GenerationDTO | None = None
    profileDirty: bool | None = None


class SeasonalCategory(Model):
    key: str
    label: str
    season: str
    applicable: bool
    songs: Page[SongDTO]


class SeasonalDTO(Page[SeasonalCategory]):
    date: date
