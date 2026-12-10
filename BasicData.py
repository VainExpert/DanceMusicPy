"""Scrape Tanzmusik data, enrich songs with music-service metadata, and seed the DB.

This script is the historical end-to-end importer: it can load base dances and
tags, scrape songs/charts/recommendations, enrich songs via Shazam, Spotify,
iTunes, Apple Music, and YouTube, then write the resulting records through Prisma.
"""

import argparse
from collections.abc import Set
from typing import Any, Dict, List
from bs4 import BeautifulSoup
import requests
from shazamio import Shazam, HTTPClient
from shazamio.exceptions import FailedDecodeJson
from aiohttp_retry import ExponentialRetry
import aiohttp
import asyncio
from prisma import Prisma
import random
import json
import spotipy
from datetime import datetime, timedelta
import traceback
import urllib3
import os
import re
import time
import httpx
from pathlib import Path
from spotipy.oauth2 import SpotifyClientCredentials
from spotipy.exceptions import SpotifyException
import spotipy
from collections import Counter
from urllib.parse import quote_plus, urljoin
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
from dotenv import load_dotenv
load_dotenv() 

CHECKPOINT_DIR = Path(os.getenv("SCRAPE_CHECKPOINT_DIR", ".scrape-checkpoints"))


def _checkpoint_path(name: str) -> Path:
  """Return the checkpoint file path for one importer stage."""

  return CHECKPOINT_DIR / f"{name}.json"


def load_checkpoint(name: str) -> dict:
  """Load a checkpoint JSON file, returning an empty state when absent."""

  path = _checkpoint_path(name)
  if not path.exists():
    return {}
  try:
    with path.open("r", encoding="utf-8") as f:
      return json.load(f)
  except (OSError, json.JSONDecodeError) as e:
    print(f"[Checkpoint] Could not read {path}: {e}. Starting with an empty checkpoint.")
    return {}


def save_checkpoint(name: str, state: dict) -> None:
  """Atomically save one checkpoint JSON file."""

  CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
  path = _checkpoint_path(name)
  tmp_path = path.with_suffix(f"{path.suffix}.tmp")
  with tmp_path.open("w", encoding="utf-8") as f:
    json.dump(state, f, ensure_ascii=False, indent=2, sort_keys=True)
  os.replace(tmp_path, path)


def _checkpoint_list(state: dict, key: str) -> list:
  """Return a mutable list from checkpoint state."""

  value = state.setdefault(key, [])
  if not isinstance(value, list):
    value = []
    state[key] = value
  return value


def _checkpoint_dict(state: dict, key: str) -> dict:
  """Return a mutable dict from checkpoint state."""

  value = state.setdefault(key, {})
  if not isinstance(value, dict):
    value = {}
    state[key] = value
  return value


def _chart_week_key(year: int, week: int) -> str:
  """Format an ISO week checkpoint key."""

  return f"{year}-W{week:02d}"


def _month_key(year: int, month: int) -> str:
  """Format a calendar month checkpoint key."""

  return f"{year}-{month:02d}"

_TANZMUSIK_HEADERS = {
  "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
  "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
  "Accept-Language": "de-DE,de;q=0.9,en-US;q=0.8,en;q=0.7",
  "Accept-Encoding": "gzip, deflate",
  "Upgrade-Insecure-Requests": "1",
}

_TANZMUSIK_CLIENT = None


def _env_bool(name: str, default: bool) -> bool:
  """Read a boolean environment variable with a safe default."""

  value = os.getenv(name)
  if value is None:
    return default
  return value.strip().lower() in {"1", "true", "yes", "on"}


def _get_tanzmusik_client() -> httpx.Client:
  """Return the shared retryable HTTP client used for Tanzmusik pages."""

  global _TANZMUSIK_CLIENT
  if _TANZMUSIK_CLIENT is None:
    timeout_s = float(os.getenv("TANZMUSIK_TIMEOUT", "90"))
    connect_timeout_s = float(os.getenv("TANZMUSIK_CONNECT_TIMEOUT", "30"))
    _TANZMUSIK_CLIENT = httpx.Client(
      headers=_TANZMUSIK_HEADERS,
      timeout=httpx.Timeout(timeout_s, connect=connect_timeout_s),
      follow_redirects=True,
      verify=False,
      trust_env=_env_bool("TANZMUSIK_TRUST_ENV", False),
    )
  return _TANZMUSIK_CLIENT


def close_tanzmusik_client() -> None:
  """Close and clear the shared Tanzmusik HTTP client."""

  global _TANZMUSIK_CLIENT
  if _TANZMUSIK_CLIENT is not None:
    _TANZMUSIK_CLIENT.close()
    _TANZMUSIK_CLIENT = None


def _reset_tanzmusik_client() -> None:
  """Force a fresh Tanzmusik client after transient transport failures."""

  close_tanzmusik_client()


def _tanzmusik_retry_wait(attempt: int) -> float:
  """Compute retry delay for Tanzmusik requests with light jitter."""

  base = _env_float("TANZMUSIK_RETRY_BACKOFF", 3.0)
  max_wait = _env_float("TANZMUSIK_MAX_RETRY_BACKOFF", 30.0)
  return min(base * attempt, max_wait) + random.uniform(0.25, 1.25)


def get_tanzmusik_page(url: str, attempts: int | None = None) -> httpx.Response:
  """Fetch a Tanzmusik page with retries for timeouts and server throttling."""

  if attempts is None:
    attempts = max(1, _env_int("TANZMUSIK_ATTEMPTS", 6))

  last_error = None
  for attempt in range(1, attempts + 1):
    try:
      response = _get_tanzmusik_client().get(url)
      if response.status_code in (429, 500, 502, 503, 504) and attempt < attempts:
        wait_s = _tanzmusik_retry_wait(attempt)
        print(f"[Tanzmusik] HTTP {response.status_code}; refreshing in {wait_s:.1f}s: {url}")
        _reset_tanzmusik_client()
        time.sleep(wait_s)
        continue
      return response
    except (httpx.TimeoutException, httpx.TransportError) as e:
      last_error = e
      if attempt == attempts:
        break
      wait_s = _tanzmusik_retry_wait(attempt)
      print(f"[Tanzmusik] Timeout/transport error; refreshing client in {wait_s:.1f}s ({attempt}/{attempts}): {url} [{type(e).__name__}]")
      _reset_tanzmusik_client()
      time.sleep(wait_s)
  raise RuntimeError(f"Tanzmusik request failed after {attempts} attempts: {url}") from last_error


_SHAZAM_RATE_LOCK = asyncio.Lock()
_SHAZAM_LAST_REQUEST_AT = 0.0
_SPOTIFY_LAST_REQUEST_AT = 0.0


def _env_float(name: str, default: float) -> float:
  """Read a float environment variable, ignoring malformed values."""

  value = os.getenv(name)
  if value is None:
    return default
  try:
    return float(value)
  except ValueError:
    return default


def _env_int(name: str, default: int) -> int:
  """Read an integer environment variable, ignoring malformed values."""

  value = os.getenv(name)
  if value is None:
    return default
  try:
    return int(value)
  except ValueError:
    return default


def _rate_jitter() -> float:
  """Return small random jitter used to spread music API requests."""

  return random.uniform(0, _env_float("MUSIC_API_REQUEST_JITTER", 0.35))


def _backoff_seconds(attempt: int, retry_after: float | None = None) -> float:
  """Compute exponential API backoff, honoring Retry-After when supplied."""

  if retry_after is not None and retry_after > 0:
    return min(retry_after, _env_float("MUSIC_API_MAX_BACKOFF", 120.0))
  base = _env_float("MUSIC_API_BACKOFF_BASE", 5.0)
  return min(base * (2 ** max(0, attempt - 1)) + _rate_jitter(), _env_float("MUSIC_API_MAX_BACKOFF", 120.0))


def _looks_rate_limited(exc: Exception) -> bool:
  """Best-effort detection for exceptions that indicate request throttling."""

  text = str(exc).lower()
  return "429" in text or "rate" in text or "too many requests" in text


async def _wait_for_shazam_slot() -> None:
  """Serialize Shazam requests so the scraper stays under a minimum interval."""

  global _SHAZAM_LAST_REQUEST_AT
  min_interval = _env_float("SHAZAM_MIN_INTERVAL", 1.5)
  async with _SHAZAM_RATE_LOCK:
    elapsed = time.monotonic() - _SHAZAM_LAST_REQUEST_AT
    wait_s = max(0.0, min_interval - elapsed) + _rate_jitter()
    if wait_s > 0:
      await asyncio.sleep(wait_s)
    _SHAZAM_LAST_REQUEST_AT = time.monotonic()


def _wait_for_spotify_slot() -> None:
  """Throttle Spotify requests using the configured minimum interval."""

  global _SPOTIFY_LAST_REQUEST_AT
  min_interval = _env_float("SPOTIFY_MIN_INTERVAL", 0.75)
  elapsed = time.monotonic() - _SPOTIFY_LAST_REQUEST_AT
  wait_s = max(0.0, min_interval - elapsed) + _rate_jitter()
  if wait_s > 0:
    time.sleep(wait_s)
  _SPOTIFY_LAST_REQUEST_AT = time.monotonic()


async def _run_shazam_search(query: str, limit: int):
  """Run a Shazam search with retries for network and rate-limit failures."""

  attempts = max(1, _env_int("SHAZAM_LOOKUP_ATTEMPTS", 4))
  for attempt in range(1, attempts + 1):
    await _wait_for_shazam_slot()
    try:
      return await shazam.search_track(query, limit=limit)
    except (aiohttp.ClientError, asyncio.TimeoutError) as e:
      if attempt == attempts:
        raise
      wait_s = _backoff_seconds(attempt)
      print(f"[Shazam] Backing off {wait_s:.1f}s after {type(e).__name__} for '{query}'")
      await asyncio.sleep(wait_s)
    except Exception as e:
      if attempt == attempts or not _looks_rate_limited(e):
        raise
      wait_s = _backoff_seconds(attempt)
      print(f"[Shazam] Backing off {wait_s:.1f}s after possible rate limit for '{query}': {e}")
      await asyncio.sleep(wait_s)


def _spotify_retry_after(exc: SpotifyException) -> float | None:
  """Extract Spotify's Retry-After header from an exception when present."""

  headers = getattr(exc, "headers", None) or {}
  retry_after = headers.get("Retry-After") or headers.get("retry-after")
  if retry_after is None:
    return None
  try:
    return float(retry_after)
  except ValueError:
    return None


def _call_spotify(description: str, fn):
  """Call a Spotify operation with throttling and retry/backoff behavior."""

  attempts = max(1, _env_int("SPOTIFY_LOOKUP_ATTEMPTS", 4))
  for attempt in range(1, attempts + 1):
    _wait_for_spotify_slot()
    try:
      return fn()
    except SpotifyException as e:
      status = getattr(e, "http_status", None)
      retryable = status in (429, 500, 502, 503, 504) or _looks_rate_limited(e)
      if attempt == attempts or not retryable:
        raise
      wait_s = _backoff_seconds(attempt, _spotify_retry_after(e))
      print(f"[Spotify] Backing off {wait_s:.1f}s after HTTP {status} for {description}")
      time.sleep(wait_s)
    except Exception as e:
      if attempt == attempts or not _looks_rate_limited(e):
        raise
      wait_s = _backoff_seconds(attempt)
      print(f"[Spotify] Backing off {wait_s:.1f}s after possible rate limit for {description}: {e}")
      time.sleep(wait_s)

christmas_songs = [
    'Jingle Bells',
    'Silent Night (Stille Nacht)',
    'O Holy Night',
    'Deck the Halls',
    'Hark! The Herald Angels Sing',
    'Joy to the World',
    'The First Noel',
    'Feliz Navidad',
    'Rudolph the Red-Nosed Reindeer',
    'Frosty the Snowman',
    'Have Yourself a Merry Little Christmas',
    'White Christmas',
    'It\'s Beginning to Look a Lot Like Christmas',
    'Rockin\' Around the Christmas Tree',
    'Santa Claus Is Coming to Town',
    'Let It Snow! Let It Snow! Let It Snow!',
    'All I Want for Christmas Is You',
    'The Christmas Song (Chestnuts Roasting on an Open Fire)',
    'Winter Wonderland',
    'Do They Know It\'s Christmas?',
    'O Tannenbaum',
    'Leise rieselt der Schnee',
    'Kling, Glöckchen, klingelingeling',
    'Es ist ein Ros entsprungen',
    'Ihr Kinderlein, kommet',
    'Weihnacht',
    'Christmas',
    'Christmas Tree',
    'Santa',
    'X-Mas',
    'X-mas',
    'Xmas',
    'xmas',
    'Glöckchen',
    'Schnee',
    'Snow',
    'Bells',
    'Rudolph'
]

halloween_songs = [
    'Thriller',
    'Ghostbusters',
    'Monster Mash',
    'Somebody\'s Watching Me',
    'This Is Halloween',
    'Highway to Hell',
    'Disturbia',
    'Spooky, Scary Skeletons',
    'Time Warp',
    'Superstition',
    'Black Magic Woman',
    'Bury a Friend',
    'Sympathy for the Devil',
    'People Are Strange',
    'Dead Man\'s Party',
    'Season of the Witch',
    'I Put a Spell on You',
    'Dragula',
    'Dracula',
    'Werewolves of London',
    'Bark at the Moon',
    'Die Hexen kommen',
    'Totentanz',
    'Mein Teil',
    'Geist',
    'Zombie',
    'Ghost',
    'Dracula',
    'Skeleton',
    'Halloween',
    'Witch',
    'Hexe'
]

easter_songs = [
    'Christ the Lord Is Risen Today',
    'Because He Lives',
    'Up from the Grave He Arose',
    'He Lives',
    'In Christ Alone',
    'The Old Rugged Cross',
    'Were You There?',
    'Glorious Day (Living He Loved Me)',
    'My Redeemer Lives',
    'Amazing Grace',
    'Hosanna',
    'At the Cross',
    'How Great Thou Art',
    'O Praise the Name (Anástasis)',
    'Via Dolorosa',
    'Lead Me to the Cross',
    'The Lion and the Lamb',
    'Easter Song',
    'Is He Worthy?',
    'Christ ist erstanden',
    'Erstanden ist der heilig Christ',
    'Wir wollen alle fröhlich sein',
    'Ostern',
    'Easter',
    'Osterhase',
    'Easter Bunny'
]

wedding_songs = [
    'At Last',
    'All of Me',
    'A Thousand Years',
    'Marry Me',
    'Perfect',
    'Canon in D',
    'Thinking Out Loud',
    'I Will Always Love You',
    'Can\'t Help Falling in Love',
    'Make You Feel My Love',
    'The Way You Look Tonight',
    'Endless Love',
    'You Are the Best Thing',
    'Here Comes the Sun',
    'Your Song',
    'I Don\'t Want to Miss a Thing',
    'How Long Will I Love You',
    'From This Moment On',
    'Love on Top',
    'I Choose You',
    ' Ja ',
    'Dir gehört mein Herz',
    'Liebe ist',
    'Du lässt mich sein, so wie ich bin',
    'Warum hast du nicht nein gesagt',
    'Hochzeit',
    'Wedding'
]

silvester_songs = [
    "Silvester",
    "Neujahr",
    "Neujahrs",
    "Guten Rutsch",
    "Happy New Year",
    "New Year",
    "New Year's",
    "Auld Lang Syne",
    "Countdown",
    "Jahreswechsel",
    "Feuerwerk",
    "Fireworks",
    "Mitternacht",
    "Midnight",
    "Champagne",
    "Sekt",
    "Prosit Neujahr",
]

valentines_songs = [
    "Valentinstag",
    "Valentine",
    "Valentines",
    "Valentine's",
    "Valentine’s",
    "Valentine's Day",
    "Be My Valentine",
    "My Funny Valentine",
    "Valentine Day",
]

fasching_songs = [
    "Fasching",
    "Karneval",
    "Fastnacht",
    "Rosenmontag",
    "Weiberfastnacht",
    "Helau",
    "Alaaf",
    "Jeck",
    "Narr",
    "Narren",
    "Mardi Gras",
    "Carnival",
    "Polonaise",
    "Schunkeln",
    "Viva Colonia",
    "Kölle Alaaf",
]

oktoberfest_songs = [
    "Oktoberfest",
    "Wiesn",
    "Wies'n",
    "Bierzelt",
    "Ein Prosit",
    "O'zapft",
    "O'zapft is",
    "Dirndl",
    "Lederhosen",
    "Maß",
    "Masskrug",
    "Maßkrug",
    "Beerfest",
]

def parse_args() -> argparse.Namespace:
  """Parse scraper CLI options, including resume point support."""

  p = argparse.ArgumentParser(description="Scrape tanzmusik website.")
  p.add_argument("--last-artist", type=str, default="", help="last processed artist; scraping resumes with the next artist (optional override)")
  p.add_argument("--no-auto-resume", action="store_true", help="start scraping from the first artist instead of resuming from the newest song in the database")
  p.add_argument(
    "--only-artists",
    nargs="+",
    default=None,
    help="scrape only these artist names from the Tanzmusik index",
  )
  p.add_argument(
    "--skip-existing",
    action="store_true",
    help="skip songs that already exist in the database for the same artist",
  )
  return p.parse_args()

async def get_shazam_tracks(song_data):
  """Search Shazam for a scraped song and return normalized candidate tracks."""

  # Robust Shazam lookup.
  # Uses shazamio HTTPClient retries (see shazam init below) and additionally
  # retries on FailedDecodeJson / ContentType errors which can happen after 429/5xx.

  title = (song_data.get('song_title') or "").replace("#", "").replace("%", "").strip()
  artist = (song_data.get('artist') or "").replace("#", "").replace("%", "").strip()

  if not title or not artist:
    return []

  query = f"{artist} {title}".strip()

  shazam_tracks = None
  try:
    shazam_tracks = await _run_shazam_search(query, limit=5)
  except Exception as e:
    # shazamio sometimes bubbles decode problems as generic Exceptions
    print(f"[Shazam] Unexpected error for '{query}': {e}")
    return []

  hits = (((shazam_tracks or {}).get('tracks') or {}).get('hits') or [])
  return_tracks = []

  for track in hits:
    heading = track.get('heading') or {}
    stores = track.get('stores') or {}
    images = track.get('images') or {}

    current_track = {
      'artist': heading.get('subtitle', "") or "",
      'title': heading.get('title', "") or "",
      'apple_url': "",
      'image': images.get('default', "") or "",
    }

    apple = stores.get('apple')
    if apple:
      for action in (apple.get('actions') or []):
        if action.get('type') == 'uri' and action.get('uri'):
          current_track['apple_url'] = action['uri']
          break

    return_tracks.append(current_track)

  return return_tracks

_SPOTIFY = None
_ARTIST_GENRE_CACHE: dict[str, list[str]] = {}


def _get_spotify_client() -> spotipy.Spotify:
    """Create or reuse the Spotify client configured from environment secrets."""

    global _SPOTIFY
    if _SPOTIFY is None:
        client_id = os.getenv("SPOTIPY_CLIENT_ID")
        client_secret = os.getenv("SPOTIPY_CLIENT_SECRET")
        if not client_id or not client_secret:
            raise RuntimeError(
                "Missing SPOTIPY_CLIENT_ID / SPOTIPY_CLIENT_SECRET in env/.env"
            )
        auth = SpotifyClientCredentials(client_id=client_id, client_secret=client_secret)
        _SPOTIFY = spotipy.Spotify(auth_manager=auth)
    return _SPOTIFY


def _get_artist_genres(spotify: spotipy.Spotify, artist_id: str) -> list[str]:
    """Fetch and cache Spotify genre labels for one artist id."""

    if not artist_id:
        return []
    cached = _ARTIST_GENRE_CACHE.get(artist_id)
    if cached is not None:
        return cached
    try:
        data = _call_spotify(f"artist genres {artist_id}", lambda: spotify.artist(artist_id))
        genres = data.get("genres") or []
    except Exception as e:
        print(f"[Spotify] genre lookup failed for artist id {artist_id}: {e}")
        genres = []
    _ARTIST_GENRE_CACHE[artist_id] = genres
    return genres


def _pick_primary_genre(genres: list[str]) -> str:
    """Choose the most common normalized genre from a candidate list."""

    # pick the most frequent genre across artists (or empty)
    if not genres:
        return ""
    counts = Counter([g.strip().lower() for g in genres if g and g.strip()])
    return counts.most_common(1)[0][0] if counts else ""


async def get_spotify_tracks(song_data, limit: int = 5):
    """Search Spotify for a scraped song and return metadata candidates."""

    spotify = _get_spotify_client()

    title = (song_data.get("song_title") or song_data.get("title") or "").replace("#", "").replace("%", "").strip()
    artist = (song_data.get("artist") or "").replace("#", "").replace("%", "").strip()
    if not title or not artist:
        return []

    query = f"{artist} {title}"
    results = _call_spotify(
        f"track search '{query}'",
        lambda: spotify.search(q=query, limit=limit, type="track"),
    )
    track_info_list = []

    for track in (results.get("tracks") or {}).get("items") or []:
        track_name = track.get("name") or ""
        track_url = ((track.get("external_urls") or {}).get("spotify")) or ""

        artists = track.get("artists") or []
        artist_names = [a.get("name") for a in artists if a.get("name")]
        artist_ids = [a.get("id") for a in artists if a.get("id")]

        # album art + release
        album = track.get("album") or {}
        images = album.get("images") or []
        image_url = images[0].get("url") if images else ""
        release = album.get("release_date") or ""

        # NEW: genres (from artists)
        all_genres: list[str] = []
        for aid in artist_ids:
            all_genres.extend(_get_artist_genres(spotify, aid))

        # normalize + dedupe (keep order)
        seen = set()
        genres_unique = []
        for g in all_genres:
            g2 = (g or "").strip().lower()
            if g2 and g2 not in seen:
                seen.add(g2)
                genres_unique.append(g2)

        track_info_list.append(
            {
                "title": track_name,
                "spotify_url": track_url,
                "artists": artist_names,
                "image": image_url,
                "release": release,
                "genres": genres_unique,                 # NEW
                "genre": _pick_primary_genre(genres_unique),  # NEW
            }
        )

    return track_info_list


def _norm_text(s):
  """Normalize text for loose service-result matching."""

  if s is None:
    return ""
  s = str(s).lower().strip()
  s = s.replace("’", "'")
  out = []
  for ch in s:
    if ch.isalnum() or ch.isspace():
      out.append(ch)
  return " ".join("".join(out).split())


_ITUNES_SEARCH_URL = "https://itunes.apple.com/search"

async def get_itunes_tracks(song_data, country="de", limit=5):
  """Search the public iTunes API for a scraped song."""

  title = (song_data.get('song_title') or song_data.get('title') or "").replace("#", "").replace("%", "").strip()
  artist = (song_data.get('artist') or "").replace("#", "").replace("%", "").strip()

  if not title or not artist:
    return []

  term = f"{artist} {title}".strip()
  params = {
    "term": term,
    "media": "music",
    "entity": "song",
    "limit": limit,
    "country": country,
  }

  timeout = aiohttp.ClientTimeout(total=20)
  data = None

  async with aiohttp.ClientSession(timeout=timeout) as session:
    for attempt in range(5):
      try:
        async with session.get(_ITUNES_SEARCH_URL, params=params) as resp:
          if resp.status in (429, 500, 502, 503, 504):
            if attempt == 4:
              print(f"[iTunes] Failed for '{term}': HTTP {resp.status}")
              return []
            continue

          data = await resp.json(content_type=None)
        break
      except (aiohttp.ClientError, aiohttp.ContentTypeError, asyncio.TimeoutError, ValueError) as e:
        if attempt == 4:
          print(f"[iTunes] Failed for '{term}': {e}")
          return []

  results = (data or {}).get("results") or []
  out = []

  for r in results:
    release_iso = r.get("releaseDate") or ""
    release = ""
    if isinstance(release_iso, str) and len(release_iso) >= 10:
      release = release_iso[:10]  # YYYY-MM-DD

    out.append(
      {
        "title": r.get("trackName") or "",
        "artist": r.get("artistName") or "",
        "itunes_url": r.get("trackViewUrl") or "",
        "preview_url": r.get("previewUrl") or "",
        "image": r.get("artworkUrl100") or "",
        "release": release,
        "track_id": r.get("trackId") or "",
        "genre": r.get("primaryGenreName") or "",
      }
    )

  return out


async def get_apple_music_tracks(song_data, storefront="de", limit=5):
  """Search Apple Music when an API developer token is configured."""

  dev_token = os.getenv("APPLE_MUSIC_DEV_TOKEN")
  if not dev_token:
    # Apple Music API needs a developer token; keep it silent here so BasicData can still run without it.
    return []

  title = (song_data.get('song_title') or song_data.get('title') or "").replace("#", "").replace("%", "").strip()
  artist = (song_data.get('artist') or "").replace("#", "").replace("%", "").strip()

  if not title or not artist:
    return []

  term = f"{artist} {title}".strip()
  url = f"https://api.music.apple.com/v1/catalog/{storefront}/search"
  headers = {"Authorization": f"Bearer {dev_token}"}
  params = {
    "term": term,
    "types": "songs",
    "limit": limit,
  }

  timeout = aiohttp.ClientTimeout(total=20)
  data = None

  async with aiohttp.ClientSession(timeout=timeout) as session:
    for attempt in range(5):
      try:
        async with session.get(url, params=params, headers=headers) as resp:
          if resp.status in (401, 403):
            # invalid/expired token
            if attempt == 0:
              print(f"[AppleMusic] Token rejected (HTTP {resp.status}). Set APPLE_MUSIC_DEV_TOKEN.")
            return []

          if resp.status in (429, 500, 502, 503, 504):
            if attempt == 4:
              print(f"[AppleMusic] Failed for '{term}': HTTP {resp.status}")
              return []
            continue

          data = await resp.json(content_type=None)
        break
      except (aiohttp.ClientError, aiohttp.ContentTypeError, asyncio.TimeoutError, ValueError) as e:
        if attempt == 4:
          print(f"[AppleMusic] Failed for '{term}': {e}")
          return []

  songs = (((data or {}).get("results") or {}).get("songs") or {}).get("data") or []
  out = []

  for item in songs:
    attrs = item.get("attributes") or {}
    art = attrs.get("artwork") or {}
    img = art.get("url") or ""
    genre_names = attrs.get("genreNames") or []
    genre = genre_names[0] if genre_names else ""
    if img:
      img = img.replace("{w}", "500").replace("{h}", "500")

    release = attrs.get("releaseDate") or ""
    if isinstance(release, str) and len(release) >= 10:
      release = release[:10]
    else:
      release = ""

    out.append(
      {
        "title": attrs.get("name") or "",
        "artist": attrs.get("artistName") or "",
        "apple_music_url": attrs.get("url") or "",
        "image": img,
        "release": release,
        "id": item.get("id") or "",
        "genre": genre,
      }
    )

  return out

def _extract_yt_initial_data(html: str) -> dict | None:
    """
    Robust-ish extractor for ytInitialData JSON by brace matching.
    """
    # find the first occurrence of "ytInitialData"
    idx = html.find("ytInitialData")
    if idx == -1:
        return None

    # find the first '{' after that
    start = html.find("{", idx)
    if start == -1:
        return None

    depth = 0
    for i in range(start, len(html)):
        ch = html[i]
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                blob = html[start : i + 1]
                try:
                    return json.loads(blob)
                except Exception:
                    return None
    return None

def _walk_video_renderers(data: dict) -> list[dict]:
    """
    Pull videoRenderer objects out of YouTube search results JSON.
    """
    out = []

    try:
        contents = data["contents"]["twoColumnSearchResultsRenderer"]["primaryContents"][
            "sectionListRenderer"
        ]["contents"]
    except Exception:
        return out

    # traverse possible structures
    for c in contents:
        item_section = c.get("itemSectionRenderer")
        if not item_section:
            continue
        for item in item_section.get("contents", []) or []:
            vr = item.get("videoRenderer")
            if vr:
                out.append(vr)
    return out

def _score_yt_title(title: str) -> int:
    """Score a YouTube title by how likely it is to be a lyrics video."""

    t = (title or "").lower()

    score = 0
    # strongly prefer lyrics/lyric video
    if "lyric video" in t:
        score += 6
    if "lyrics" in t or "lyric" in t:
        score += 4
    if "songtext" in t or "lyrics deutsch" in t:
        score += 2

    # avoid mismatches
    if "live" in t:
        score -= 4
    if "cover" in t:
        score -= 4
    if "karaoke" in t:
        score -= 3
    if "reaction" in t:
        score -= 3

    # “official video” often is not what you want (but don’t hard-ban it)
    if "official video" in t:
        score -= 2

    return score

def find_youtube_lyrics_video_url(song_title: str, artist: str, timeout_s: int = 15, attempts: int = 3) -> str:
  """
  Returns a YouTube URL pointing to a lyrics/lyric-video candidate for the song.
  NOTE: this scrapes YouTube HTML and can break if YouTube changes markup.
  """
  title = (song_title or "").strip()
  art = (artist or "").strip()
  if not title or not art:
    return ""

  query = f'{art} {title} "lyric video"'
  url = "https://www.youtube.com/results?search_query=" + quote_plus(query)

  headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "de-DE,de;q=0.9,en;q=0.8",
    "Accept-Encoding": "gzip, deflate",
  }

  timeout_s = timeout_s or 15
  r = None
  for attempt in range(1, attempts + 1):
    try:
      r = requests.get(url, headers=headers, timeout=timeout_s)
      if r.status_code in (429, 500, 502, 503, 504) and attempt < attempts:
        time.sleep(min(2 ** (attempt - 1), 8))
        continue
      break
    except requests.RequestException as e:
      if attempt == attempts:
        print(f"[YouTube] Skipping lyrics lookup for '{art} - {title}': {e}")
        return ""
      time.sleep(min(2 ** (attempt - 1), 8))

  if r is None:
    return ""

  if r.status_code != 200:
    print(f"[YouTube] Skipping lyrics lookup for '{art} - {title}': HTTP {r.status_code}")
    return ""

  data = _extract_yt_initial_data(r.text)
  if not data:
    return ""

  videos = _walk_video_renderers(data)
  if not videos:
    return ""

  best = ("", -10**9)

  for vr in videos[:20]:
    vid = vr.get("videoId") or ""
    runs = (((vr.get("title") or {}).get("runs")) or [])
    title_text = runs[0].get("text") if runs else ""
    if not vid or not title_text:
      continue

    score = _score_yt_title(title_text)

    # small bonus if artist name appears
    if art.lower() in title_text.lower():
      score += 2

    if score > best[1]:
      best = (vid, score)

  video_id = best[0]
  return f"https://www.youtube.com/watch?v={video_id}" if video_id else ""

def _norm(s: str | None) -> str:
  """Normalize chart song identifiers for previous-placement matching."""

  if not s:
      return ""
  s = s.lower().strip()
  s = s.replace("’", "'")
  s = re.sub(r"\s+", " ", s)
  return s

def _song_key(song: dict) -> tuple[str, str]:
  """Build a normalized ``(title, artist)`` key for a chart song row."""

  return (_norm(song.get("title")), _norm(song.get("artist")))

def add_previous_placement(charts_data):
  """Annotate monthly chart rows with each song's previous placement."""

  # First chart: no previous
  for song in charts_data[0].get("songs", []):
    song["previous_position"] = -1

  for i in range(1, len(charts_data)):
    current_chart = charts_data[i]
    previous_chart = charts_data[i - 1]

    # Build lookup: (title, artist) -> position
    prev_lookup = {}
    for s in previous_chart.get("songs", []):
      key = _song_key(s)
      if key != ("", ""):
        prev_lookup[key] = s.get("chart_position", -1)

    for song in current_chart.get("songs", []):
      key = _song_key(song)
      song["previous_position"] = prev_lookup.get(key, -1)

  return charts_data

async def order_songs_by_rank(songs, avg_score=0.0, min_votes=10, alpha=0.6, beta=0.4):
    """
    Orders song objects based on the combined rank of normalized user score, votes, and dance ratings.
    
    Parameters:
        songs (list): List of song dictionaries with 'score', 'votes', and 'dances' (list of dicts with 'name' and 'rating').
        avg_score (float): The average score across all songs in the dataset (in -1 to +1 range). Default is 0.0.
        min_votes (int): The minimum number of votes required for credibility. Default is 10.
        alpha (float): Weight for the user score. Default is 0.6.
        beta (float): Weight for the average dance rating. Default is 0.4.

    Returns:
        list: List of song objects, ordered by their combined rank.
    """
    
    async def calculate_combined_rank(song):
        """Calculate one chart candidate's weighted score."""

        user_score = song['score']
        votes = song['votes']
        
        # Normalize the user score from -1 to 1 to a 0 to 1 scale
        normalized_user_score = (user_score + 1) / 2
        
        # Normalize the average score (avg_score) similarly
        normalized_avg_score = (avg_score + 1) / 2
        
        # Calculate weighted score using Bayesian average with normalized scores
        weighted_score = ((votes * normalized_user_score) + (normalized_avg_score * min_votes)) / (votes + min_votes)

        get_artist = await prisma.artist.find_first(
          where = {
            'name': song['artist']
          }
        )

        get_song = await prisma.song.find_first(
          where = {
            'title': song['title'],
            'artistId': get_artist.id
          }
        )

        get_dances = await prisma.dancesong.find_many(
          where = {
            'songId': get_song.id
          }
        )
        
        # Calculate normalized average dance rating
        avg_dance_rating = sum((dance.rating - 1) / 9 for dance in get_dances) / len(get_dances)
        
        # Calculate the combined rank using the weighted formula
        combined_rank = alpha * weighted_score + beta * avg_dance_rating
        return combined_rank
    
    # Add a 'rank' key to each song object based on the calculated combined rank
    for song in songs:
        song['chart_score'] = await calculate_combined_rank(song)
    
    # Sort the songs by the 'rank' in descending order (higher rank first)
    songs_sorted = sorted(songs, key=lambda x: x['chart_score'], reverse=True)

    for idx, song in enumerate(songs_sorted):
      song['chart_position'] = idx+1

    return songs_sorted

async def get_cat_songs(categories, date, tag_names=None, songs_per_cat: int = 3):
  """
  categories: list like [{"cat": "Weihnachten", "songs": []}, {"cat": "Cha Cha Cha", "songs": []}, ...]
  date: datetime
  tag_names: optional list/set of tag category names (defaults to tag_list)
  """

  tag_set = set(tag_names or tag_list)

  def _cat_name(x):
    """Normalize category objects from DB or website data to a plain name."""

    # categories sometimes accidentally contain prisma objects -> normalize to string
    if isinstance(x, str):
      return x
    return getattr(x, "tag", None) or getattr(x, "name", None) or str(x)

  for category in categories:
    cat = _cat_name(category.get("cat"))
    category["cat"] = cat  # normalize in-place
    category["songs"] = []

    # allow songs with unknown release OR released before date
    song_release_filter = {"OR": [{"release": {"lte": date}}, {"release": None}]}

    if cat in tag_set:
      rows = await prisma.songtag.find_many(
        where={
          "tagName": cat,                 # ✅ category["cat"], not the whole dict
          "song": {"is": song_release_filter},
        },
        include={"song": {"include": {"artist": True}}},
      )
      candidates = [r.song for r in rows if r.song is not None]
    else:
      rows = await prisma.dancesong.find_many(
        where={
          "danceName": cat,               # ✅ category["cat"], not the whole dict
          "song": {"is": song_release_filter},
        },
        include={"song": {"include": {"artist": True}}},
      )
      candidates = [r.song for r in rows if r.song is not None]

    # pick unique songs
    seen = set()
    random.shuffle(candidates)
    for s in candidates:
      artist_name = (s.artist.name if getattr(s, "artist", None) else "").strip()
      key = (s.title.strip().lower(), artist_name.lower())
      if key in seen:
        continue
      seen.add(key)
      category["songs"].append({"title": s.title, "artist": artist_name})
      if len(category["songs"]) >= songs_per_cat:
        break

  return categories

  
async def get_all_tag_names() -> Set[str]:
    """Return all tag names currently present in the database."""

    # Prefer DB instead of hardcoded tag_list
    tags = await prisma.tag.find_many()
    return {t.tag for t in tags}

async def get_applicable_seasonal_tag_names(date: datetime) -> List[str]:
    """Return seasonal tags whose month specification includes ``date``."""

    # Uses Tag.season like "11-12" or "2" etc.
    tags = await prisma.tag.find_many()
    out: List[str] = []
    for t in tags:
        if not t.season:
            continue
        try:
            months = [int(x) for x in t.season.split("-") if x.strip().isdigit()]
        except Exception:
            continue
        if date.month in months:
            out.append(t.tag)
    # stable order (optional): keep DB order; de-dupe while preserving order
    seen = set()
    deduped = []
    for x in out:
        if x not in seen:
            seen.add(x)
            deduped.append(x)
    return deduped

async def build_week_categories(
    date: datetime,
    all_types: List[str],
    base_dance_categories: List[Dict[str, Any]] | None = None,
) -> List[Dict[str, Any]]:
  """
  Policy:
    - If seasonal tags apply: 2 dance categories + ALL applicable seasonal categories
    - Else: 3 dance categories
  """
  seasonals = await get_applicable_seasonal_tag_names(date)
  dance_needed = 2 if seasonals else 3

  categories: List[Dict[str, Any]] = []
  used_dance_names: Set[str] = set()
  used_types: Set[str] = set()

  # 1) Take up to N dance categories from website recommendation (if provided)
  if base_dance_categories:
    for c in base_dance_categories:
      name = (c.get("cat") or "").strip()
      if not name or name in used_dance_names:
        continue

      d = await prisma.dance.find_first(where={"name": name})
      if not d:
        continue  # skip unknown categories

      categories.append({"cat": name, "songs": []})
      used_dance_names.add(name)
      used_types.add(d.type)

      if len(categories) >= dance_needed:
        break

  # 2) Fill missing dance categories, prefer types not used yet
  remaining_types = [t for t in all_types if t not in used_types]
  random.shuffle(remaining_types)

  while len(categories) < dance_needed:
    pick_type = remaining_types.pop(0) if remaining_types else random.choice(all_types)
    dances = await prisma.dance.find_many(where={"type": pick_type})
    if not dances:
      continue
    pick = random.choice(dances).name
    if pick in used_dance_names:
      continue
    categories.append({"cat": pick, "songs": []})
    used_dance_names.add(pick)
    used_types.add(pick_type)

  # 3) Add ALL applicable seasonal categories (can exceed 3 total)
  for tag in seasonals:
    categories.append({"cat": tag, "songs": []})

  return categories

async def get_dances():
  """Seed the Dance table from the local ``danceDB.json`` file."""

  with open('danceDB.json') as f:
    danceDB = json.load(f)
    print("Loaded all Dances")
    print()
  
  for dance in danceDB['danceDB']:
    create_dance = await prisma.dance.create(
      data = {
        "name": dance['nameDe'],
        "meter": dance['meter'],
        "bpm": dance['bpm'],
        "mpm": dance['mpm'],
        "type": dance['typeDe']
      }
    )
    print(f"Successfully added Dance {dance['nameDe']}")
  print()

async def get_tags():
  """Seed the predefined seasonal tags and their month ranges."""

  for i in range(len(tag_list)):
    create_tag = await prisma.tag.create(
      data = {
        'tag': tag_list[i],
        'season': season_list[i]
      }
    )
    print(f"Successfully added Tag {tag_list[i]}")
  print()

async def get_last_processed_artist_name() -> str:
  """Return the artist for the newest song in the database, if one exists."""

  last_song = await prisma.song.find_first(
    order={"id": "desc"},
    include={"artist": True},
  )
  if last_song is None or last_song.artist is None:
    return ""
  return last_song.artist.name

async def get_or_create_artist(name: str):
  """Return an artist row, creating it when the targeted scraper finds a new artist."""

  artist = await prisma.artist.find_first(
    where = {
      'name': name
    }
  )
  if artist is not None:
    return artist

  artist = await prisma.artist.create(
    data = {
      'name': name
    }
  )
  print(f"Successfully added Artist {name}")
  return artist

def get_resume_start_index(artist_names: list[str], last_artist: str) -> int | None:
  """Find the artist after ``last_artist`` in the Tanzmusik artist list."""

  normalized_last_artist = _norm_text(last_artist)
  if not normalized_last_artist:
    return 0

  for idx, artist_name in enumerate(artist_names):
    if _norm_text(artist_name) == normalized_last_artist:
      return idx + 1

  return None

async def get_songs(
  last_artist="",
  auto_resume=True,
  only_artists: set[str] | None = None,
  skip_existing: bool = False,
):
  """Scrape artists and songs, enrich metadata, and create song relations."""
  
  start_url = "https://www.tanzmusik-online.de/music"

  page = get_tanzmusik_page(start_url)

  if page.status_code == 200:
    content = page.content
  else:
    print("Gesamt Webseite nicht erreichbar")
    return False

  soup = BeautifulSoup(content, 'html.parser')

  interpreten_divs = soup.find_all('div', class_='col-lg-3 col-md-4 col-sm-6 col-xs-offset-1 col-xs-12')
  """
  interpreten = [div.find('a').get_text() for div in interpreten_divs if div.find('a')]
  for interpret in interpreten:
    create_artist = await prisma.artist.create(
        data = {
            'name': interpret
        }
      )
    print(f"Successfully added Artist {interpret}")
  print()
  """
  artist_links = [
    {
      "name": div.find('a').get_text(strip=True),
      "url": urljoin(start_url, div.find('a')['href']),
    }
    for div in interpreten_divs
    if div.find('a')
  ]

  if only_artists:
    requested_artist_names = {_norm_text(name) for name in only_artists if _norm_text(name)}
    before_count = len(artist_links)
    artist_links = [
      artist
      for artist in artist_links
      if _norm_text(artist["name"]) in requested_artist_names
    ]
    found_artist_names = {_norm_text(artist["name"]) for artist in artist_links}
    missing_requested = requested_artist_names - found_artist_names
    print(f"Targeted artist scrape: {len(artist_links)} of {before_count} Tanzmusik artists selected.")
    if missing_requested:
      print("Requested artist name(s) not found on Tanzmusik:")
      for name in sorted(missing_requested):
        print(f"- {name}")
    if not artist_links:
      print("No matching artist pages to scrape.")
      return False

  start = 0
  resume_artist = last_artist.strip()
  if only_artists:
    auto_resume = False
  if not resume_artist and auto_resume:
    resume_artist = await get_last_processed_artist_name()
    if resume_artist:
      print(f"Auto-resume detected newest DB song artist: {resume_artist}")

  links = [artist["url"] for artist in artist_links]
  if last_artist:
    print(f"Manual resume artist override: {last_artist}")
  if resume_artist:
    artist_names = [artist["name"] for artist in artist_links]
    start = get_resume_start_index(artist_names, resume_artist)
    if start is None:
      print(f"Could not find last processed artist '{resume_artist}' in the Tanzmusik artist list.")
      print("Aborting to avoid duplicate song imports. Use --no-auto-resume to force a full scrape from the beginning.")
      return False
    if start >= len(links):
      print(f"Last processed artist '{resume_artist}' is the final artist in the Tanzmusik list; no new artist pages to scrape.")
      return True
    print(f"Starting from next artist after '{resume_artist}': {artist_names[start]} (index {start})")

  failed_artist_pages = []
  last_link = ""
  existing_song_keys: set[tuple[str, str]] = set()

  if skip_existing:
    existing_songs = await prisma.song.find_many(include={"artist": True})
    existing_song_keys = {
      (_norm_text(song.title), _norm_text(song.artist.name if getattr(song, "artist", None) else ""))
      for song in existing_songs
    }
    print(f"Skip-existing mode loaded {len(existing_song_keys)} existing DB song key(s).")

  try:
    for idx in range(start, len(links)):

      link = links[idx]
      last_link = link
      
      page = get_tanzmusik_page(link)
      if page.status_code == 200:
        content = page.content
      else:
        print(f"Interpreten Webseite nicht erreichbar: {link} (HTTP {page.status_code})")
        failed_artist_pages.append(link)
        continue
      
      soup = BeautifulSoup(content, 'html.parser')

      song_rows = []

      page_idx = 0
      pages = 1
        
      pull_rights = soup.find_all('div', class_='pull-right')
      for div in pull_rights:
        if "Seite" in div.get_text():
          pages = int(div.get_text().split("/")[1])
          break
        
      while page_idx < pages:
        page_idx += 1
        page_link = f"{link}?page={page_idx}"
        
        new_page = get_tanzmusik_page(page_link)
        if new_page.status_code == 200:
          page_content = new_page.content
        else:
          print(f"Interpreten Unterseite nicht erreichbar: {page_link} (HTTP {new_page.status_code})")
          failed_artist_pages.append(page_link)
          break

        page_soup = BeautifulSoup(page_content, 'html.parser')

        temp_song_rows = page_soup.find_all('div', class_='songRow')

        for song_row in temp_song_rows:
          song_rows.append(song_row)

      songs = []

      # Suche nach jedem Song-Container
      for song_row in song_rows:
        song_data = {}

        # Songtitel extrahieren
        title_tag = song_row.find('div', class_='songTitle').find('a')
        song_data['song_title'] = title_tag.get_text() if title_tag else None
        song_data['song_url'] = title_tag['href'] if title_tag else None
        
        # Künstlername extrahieren
        artist_tag = song_row.find('span', class_='artist').find('a')
        song_data['artist'] = artist_tag.get_text() if artist_tag else None

        song_key = (_norm_text(song_data['song_title']), _norm_text(song_data['artist']))
        if skip_existing and song_key in existing_song_keys:
          print(f"Skipping existing song {song_data['song_title']} - {song_data['artist']}")
          continue

        by_hand_checked = song_row.find('span', class_='byHandChecked')['title']
        song_data['expert_checked'] = True if "Experten" in by_hand_checked or "100" in by_hand_checked else False
        
        # Tanzarten und deren Bewertungen extrahieren
        dances = []
        for dance_div in song_row.find_all('div', class_='dances'):
            for dance in dance_div.find_all('div'):
                dance_name_tag = dance.find('a')
                if dance_name_tag:
                    dance_name = dance_name_tag.get_text()
                    # Extrahiere die Anzahl der aktiven Sterne
                    active_stars = dance.find_all('i', class_='fa fa-star active')
                    rating = len(active_stars) * 2
                    if rating < 8 and rating > 2 and not song_data['expert_checked']:
                      rating += random.randint(-2, 3)
                    dances.append({'dance': dance_name, 'rating': rating})

        song_data['dances'] = dances
        
        try:
            result = await get_shazam_tracks(song_data)
        except Exception as e:
            print(f"[Shazam] failed for {song_data['artist']} - {song_data['song_title']}: {e}")
            traceback.print_exc()  # uncomment once to see the real source
            result = []


        song_data['shazam'] = False
        song_data['apple_url'] = ""
        song_data['image'] = ""
        song_data['genre'] = ""
        if result:
          for res_song in result:
            if song_data['artist'].lower() == res_song['artist'].lower() and song_data['song_title'].lower() == res_song['title'].lower():
              song_data['shazam'] = True
              song_data['apple_url'] = res_song['apple_url']
              song_data['image'] = res_song['image']
              song_data['genre'] = res_song['genre']
              break

        try:
            result = await get_spotify_tracks(song_data)
        except Exception as e:
            print(f"[Spotify] failed for {song_data['artist']} - {song_data['song_title']}: {e}")
            # traceback.print_exc()
            result = []


        song_data['spotify_url'] = ""
        song_data['release'] = None
        if result:
          for res_song in result:
            if song_data['song_title'].lower() == res_song['title'].lower():
              for artist in res_song['artists']:
                if song_data['artist'].lower() == artist.lower():
                  song_data['spotify_url'] = res_song['spotify_url']

                  if song_data['image'] == "" and res_song['image'] != "":
                    song_data['image'] = res_song['image']
                  if song_data['genre'] == "" and res_song['genre'] != "":
                    song_data['genre'] = res_song['genre']

                  song_data['release'] = res_song['release']
                  if len(song_data['release'].split("-")) == 1:
                    song_data['release'] = f"{song_data['release']}-1-1"
                  elif len(song_data['release'].split("-")) == 2:
                    song_data['release'] = f"{song_data['release']}-1"
              
                  break

        # iTunes Search API (public, no auth)
        song_data['itunes_url'] = ""
        try:
            itunes_results = await get_itunes_tracks(song_data)
        except Exception as e:
            print(f"[iTunes] failed for {song_data['artist']} - {song_data['song_title']}: {e}")
            itunes_results = []

        if itunes_results:
          for res_song in itunes_results:
            if _norm_text(song_data['artist']) == _norm_text(res_song.get('artist')) and _norm_text(song_data['song_title']) == _norm_text(res_song.get('title')):
              song_data['itunes_url'] = res_song.get('itunes_url', "") or ""
              if song_data['image'] == "" and res_song.get('image'):
                song_data['image'] = res_song['image']
              if song_data['genre'] == "" and res_song.get('genre'):
                song_data['genre'] = res_song['genre']
              if song_data['release'] is None and res_song.get('release'):
                song_data['release'] = res_song['release']
                if len(song_data['release'].split("-")) == 1:
                  song_data['release'] = f"{song_data['release']}-1-1"
                elif len(song_data['release'].split("-")) == 2:
                  song_data['release'] = f"{song_data['release']}-1"
              break

        # Apple Music API (requires APPLE_MUSIC_DEV_TOKEN)
        song_data['apple_music_url'] = ""
        try:
            apple_music_results = await get_apple_music_tracks(song_data)
        except Exception as e:
            print(f"[AppleMusic] failed for {song_data['artist']} - {song_data['song_title']}: {e}")
            apple_music_results = []

        if apple_music_results:
          for res_song in apple_music_results:
            if _norm_text(song_data['artist']) == _norm_text(res_song.get('artist')) and _norm_text(song_data['song_title']) == _norm_text(res_song.get('title')):
              song_data['apple_music_url'] = res_song.get('apple_music_url', "") or ""
              if song_data['image'] == "" and res_song.get('image'):
                song_data['image'] = res_song['image']
              if song_data['genre'] == "" and res_song.get('genre'):
                song_data['genre'] = res_song['genre']
              if song_data['release'] is None and res_song.get('release'):
                song_data['release'] = res_song['release']
                if len(song_data['release'].split("-")) == 1:
                  song_data['release'] = f"{song_data['release']}-1-1"
                elif len(song_data['release'].split("-")) == 2:
                  song_data['release'] = f"{song_data['release']}-1"
              break
        

        song_data["youtube_lyrics_url"] = await asyncio.to_thread(
          find_youtube_lyrics_video_url,
          song_data["song_title"],
          song_data["artist"],
        )

        if not song_data['shazam'] and (song_data.get('apple_music_url') != "" or song_data.get('apple_url') != "" or song_data.get('itunes_url','') != ""):
          song_data['shazam'] = True

        if song_data['release'] is not None and (song_data['release'].split("-")[0] == "0000" or song_data['release'].split("-")[0] == "0"):
          song_data['release'] = None
        
        # Füge den extrahierten Song zu der Liste hinzu
        songs.append(song_data)

      # Ausgabe der extrahierten Daten
      for song in songs:
        print("------")
        print(f"Song: {song['song_title']} ({song['song_url']})")
        print(f"Künstler: {song['artist']}")
        print(f"Release: {song['release']}")
        print(f"Bild: {song['image']}")
        print(f"Geprüft: {song['expert_checked']}")
        for dance in song['dances']:
          print(f"Tanz: {dance['dance']} - Bewertung: {dance['rating']} Sterne")
        print(f"In Shazam: {song['shazam']}")
        print(f"Apple URL: {song['apple_url']}")
        print(f"Apple Music URL: {song.get('apple_music_url', '')}")
        print(f"iTunes URL: {song.get('itunes_url', '')}")
        print(f"Spotify URL: {song['spotify_url']}")
        print(f"Genre: {song['genre']}")
        print(f"YouTube Lyrics URL: {song['youtube_lyrics_url']}")
        print("------")

        a_artist = await get_or_create_artist(song['artist'])

        if song['release'] is not None :
          create_song = await prisma.song.create(
            data = {
              'title': song['song_title'],
              'image': song['image'],
              'artist': {
                'connect': {
                  'id': a_artist.id,
                },
              },
              'release': datetime.combine(datetime.strptime(song['release'], '%Y-%m-%d').date(), datetime.min.time()).isoformat() + 'Z',
              'checked': song['expert_checked'],
              'appleMusicUrl': song.get('apple_music_url') or song['apple_url'] or song.get('itunes_url',''),
              'spotifyUrl': song['spotify_url'],
              'youtubeUrl': song['youtube_lyrics_url'],
              'shazam': song['shazam'],
              'genre': song['genre']
            }
          )
        else:
          create_song = await prisma.song.create(
            data = {
              'title': song['song_title'],
              'image': song['image'],
              'artist': {
                'connect': {
                  'id': a_artist.id,
                },
              },
              'checked': song['expert_checked'],
              'appleMusicUrl': song.get('apple_music_url') or song['apple_url'] or song.get('itunes_url',''),
              'spotifyUrl': song['spotify_url'],
              'youtubeUrl': song['youtube_lyrics_url'],
              'shazam': song['shazam'],
              'genre': song['genre']
            }
          )

        print(f"Successfully added Song {song['song_title']} - {song['artist']}")
        if skip_existing:
          existing_song_keys.add((_norm_text(song['song_title']), _norm_text(song['artist'])))
        print("------")

        tags = []
        for title in christmas_songs:
          if song['song_title'] == title or title in song['song_title']:
            tags.append("Weihnachten")
            break

        for title in halloween_songs:
          if song['song_title'] == title or title in song['song_title']:
            tags.append("Halloween")
            break
        
        for title in easter_songs:
          if song['song_title'] == title or title in song['song_title']:
            tags.append("Ostern")
            break
        
        for title in wedding_songs:
          if song['song_title'] == title or title in song['song_title']:
            tags.append("Hochzeit")
            break
        
        for title in silvester_songs:
          if song['song_title'] == title or title in song['song_title']:
            tags.append("Silvester")
            break
        
        for title in valentines_songs:
          if song['song_title'] == title or title in song['song_title']:
            tags.append("Valentinstag")
            break

        for title in fasching_songs:
          if song['song_title'] == title or title in song['song_title']:
            tags.append("Fasching")
            break

        for title in oktoberfest_songs:
          if song['song_title'] == title or title in song['song_title']:
            tags.append("Oktoberfest")
            break
          
        for tag in tags:
          create_songtag = await prisma.songtag.create(
              data = {
                'tag': {
                  'connect': {
                    'tag': tag
                  }
                },
                'song': {
                  'connect': {
                    'id': create_song.id
                  }
                }
              }
            )
          print(f"Added Tag {tag} to Song {create_song.title}")


        for dance in song['dances']:
          create_dancesongs = await prisma.dancesong.create(
            data = {
                'song': {
                  'connect': {
                    'id': create_song.id,
                  }
                },
                'dance': {
                  'connect': {
                    'name': dance['dance'],
                  }
                },
                'rating': dance['rating'],
            }
          )

          print(f"Successfully added DanceSong {song['song_title']} = {dance['dance']}: {dance['rating']}")
        print()
  
    if failed_artist_pages:
      print("\nSong scraping did not finish completely. Failed pages:")
      for failed_page in failed_artist_pages:
        print(f"- {failed_page}")
      return False

    print("Song scraping completed successfully for all artist pages.")
    return True

  except Exception as e:
    print(e)
    print(f"\n\nStopped at {last_link}")
    return False

async def legacy_get_charts_without_checkpoints():
  """Legacy chart scraper kept for reference; get_charts below is checkpointed."""
  
  year = 2020
  week = 12
  end_year = 2026
  end_week = 8

  all_charts = []

  while not (year == end_year and week == end_week):

    chart = {}
    
    if week < 10:
      temp_week = f"0{week}"
      date = f"{year}{temp_week}"
    else:
      date = f"{year}{week}" 

    chart['week'] = week
    chart['year'] = year
    
    chart_url = f"https://www.tanzmusik-online.de/charts/{date}"

    page = get_tanzmusik_page(chart_url)
    if page.status_code == 200:
      content = page.content
    else:
      print("Chart Webseite nicht erreichbar")
      break
    
    soup = BeautifulSoup(content, 'html.parser')

    chart_songs = []

    for song_row in soup.find_all('div', class_='row songRow visibleTrigger'):
      
      song_data = {}

      title_tag = song_row.find('div', class_='songTitle').find('a')
      song_data['title'] = title_tag.get_text() if title_tag else None
      artist_tag = song_row.find('span', class_='artist').find('a')
      song_data['artist'] = artist_tag.get_text() if artist_tag else None

      song_data['score'] = int(song_row.find('div', class_='ratyBar')['data-initial-score'])
      song_data['votes'] = int(song_row.find('div', class_='votesText').find('span', class_='number').text.strip())

      chart_songs.append(song_data)
    
    chart['songs'] = chart_songs

    all_charts.append(chart)

    if week+1 > 52:
      week = 1
      year += 1
    else:
      week += 1
  
  true_charts = []

  for i in range(0, len(all_charts)):

    chart = all_charts[i]
    
    new_chart = {}
    dt = datetime.fromisocalendar(chart['year'], chart['week'], 1)  # Monday of that ISO week
    month = dt.month
    new_chart['month'] = month
    new_chart['year'] = chart['year']

    ordered_songs = await order_songs_by_rank(chart['songs'])
    new_chart['songs'] = ordered_songs

    true_charts.append(new_chart)

  true_charts = add_previous_placement(true_charts)

  for chart in true_charts:
    print("------")
    print("Chart:")
    print(f"Monat: {chart['month']}")
    print(f"Jahr: {chart['year']}")
    for song in chart['songs']:
      print(f"Song: {song['title']}")
      print(f"Künstler: {song['artist']}")
      print(f"Position: {song['chart_position']}")
      print(f"Vorherige: {song.get('previous_position', -1)}")
      print(f"Score: {song['score']}")
      print(f"Votes: {song['votes']}")

      db_artist = await prisma.artist.find_first(
        where = {
          'name': song['artist']
        }
      )

      db_song = await prisma.song.find_first(
        where = {
          'title': song['title'],
          'artistId': db_artist.id
        }
      )

      create_chart = await prisma.chart.create(
        data = {
            'year': chart['year'],
            'month': chart['month'],
            'song': {
              'connect': {
                'id': db_song.id
              }
            },
            'placement': song['chart_position'],
            'previous': song.get('previous_position', -1)
        }
      )

    print("------")

    print("Successfully added Chart")

async def legacy_get_recs_without_checkpoints():
  """Legacy recommendation scraper kept for reference; get_recs below is checkpointed."""

  year, month = 2020, 3
  end_year, end_month = 2026, 2

  all_recs = []

  while (year, month) <= (end_year, end_month):
    date_str = f"{year}-{month:02d}"
    rec_url = f"https://www.tanzmusik-online.de/recommendation/{date_str}"

    page = get_tanzmusik_page(rec_url)
    if page.status_code != 200:
        print(f"Recommendation page not reachable: {rec_url}")
        break

    soup = BeautifulSoup(page.content, "html.parser")

    categories = []
    for h2 in soup.find_all("h2"):
      songlist = h2.find_next_sibling("div", class_="songlist")
      if not songlist:
        continue

      cat_name = h2.get_text(strip=True)
      song_rows = songlist.find_all("div", class_="songRow")

      cat_data = {"cat": cat_name, "songs": []}
      for row in song_rows:
        title = row.find("div", class_="songTitle")
        artist = row.find("span", class_="artist")
        if not title or not artist:
          continue
        cat_data["songs"].append({
          "title": title.get_text(strip=True),
          "artist": artist.get_text(strip=True),
        })

      if cat_data["songs"]:
        categories.append(cat_data)

    all_recs.append({"month": month, "year": year, "categories": categories})

    month += 1
    if month == 13:
      month = 1
      year += 1

  tag_names = await get_all_tag_names()
  # build weekly recs (4 per month)
  date = datetime(2020, 3, 2)
  new_recs = []

  all_types = ["Latein", "Walzer", "Swing", "Tango", "Foxtrott"]

  for recommendation in all_recs:
    # week 1: based on website cats but enforce policy
    new_rec = {
      "week": date.isocalendar()[1],
      "year": date.year,
    }

    cats = await build_week_categories(
      date=date,
      all_types=all_types,
      base_dance_categories=recommendation.get("categories") or [],
    )
    cats = await get_cat_songs(cats, date, tag_names)
    new_rec["categories"] = cats
    new_recs.append(new_rec)

    # next 3 weeks: generated but policy still applies
    for _ in range(3):
      date = date + timedelta(days=7)
      week_rec = {
        "week": date.isocalendar()[1],
        "year": date.year,
      }
      cats = await build_week_categories(date=date, all_types=all_types, base_dance_categories=None)
      cats = await get_cat_songs(cats, date, tag_names)
      week_rec["categories"] = cats
      new_recs.append(week_rec)

    date = date + timedelta(days=7)

  # write to DB
  for recommendation in new_recs:
    for category in recommendation["categories"]:
      for song in category["songs"]:
        artist_name = song["artist"].replace("\n", "").strip()
        title = song["title"].replace("\n", "").strip()

        db_artist = await prisma.artist.find_first(where={"name": artist_name})
        if not db_artist:
          continue

        db_song = await prisma.song.find_first(where={"title": title, "artistId": db_artist.id})
        if not db_song:
          continue

        if category["cat"] in tag_list:
          await prisma.recommendation.create(
            data={
              "year": recommendation["year"],
              "week": recommendation["week"],
              "catTag": {"connect": {"tag": category["cat"]}},  # IMPORTANT: connect by tag
              "song": {"connect": {"id": db_song.id}},
            }
          )
        else:
          await prisma.recommendation.create(
            data={
              "year": recommendation["year"],
              "week": recommendation["week"],
              "catDance": {"connect": {"name": category["cat"]}},
              "song": {"connect": {"id": db_song.id}},
            }
          )

def iter_chart_weeks(start_year: int, start_week: int, end_year: int, end_week: int):
  """Yield chart weeks using the historical scraper's 52-week increment."""

  year, week = start_year, start_week
  while not (year == end_year and week == end_week):
    yield year, week
    if week + 1 > 52:
      week = 1
      year += 1
    else:
      week += 1


def iter_months(start_year: int, start_month: int, end_year: int, end_month: int):
  """Yield calendar months inclusively."""

  year, month = start_year, start_month
  while (year, month) <= (end_year, end_month):
    yield year, month
    month += 1
    if month == 13:
      month = 1
      year += 1


async def scrape_chart_week(year: int, week: int) -> dict | None:
  """Scrape one Tanzmusik chart week."""

  chart_url = f"https://www.tanzmusik-online.de/charts/{year}{week:02d}"
  page = get_tanzmusik_page(chart_url)
  if page.status_code != 200:
    print(f"Chart Webseite nicht erreichbar: {chart_url} (HTTP {page.status_code})")
    return None

  soup = BeautifulSoup(page.content, 'html.parser')
  chart_songs = []

  for song_row in soup.find_all('div', class_='row songRow visibleTrigger'):
    song_data = {}

    title_tag = song_row.find('div', class_='songTitle').find('a')
    song_data['title'] = title_tag.get_text() if title_tag else None
    artist_tag = song_row.find('span', class_='artist').find('a')
    song_data['artist'] = artist_tag.get_text() if artist_tag else None

    song_data['score'] = int(song_row.find('div', class_='ratyBar')['data-initial-score'])
    song_data['votes'] = int(song_row.find('div', class_='votesText').find('span', class_='number').text.strip())
    chart_songs.append(song_data)

  return {"week": week, "year": year, "songs": chart_songs}


async def scrape_recommendation_month(year: int, month: int) -> dict | None:
  """Scrape one Tanzmusik recommendation month."""

  date_str = _month_key(year, month)
  rec_url = f"https://www.tanzmusik-online.de/recommendation/{date_str}"
  page = get_tanzmusik_page(rec_url)
  if page.status_code != 200:
    print(f"Recommendation page not reachable: {rec_url} (HTTP {page.status_code})")
    return None

  soup = BeautifulSoup(page.content, "html.parser")
  categories = []
  for h2 in soup.find_all("h2"):
    songlist = h2.find_next_sibling("div", class_="songlist")
    if not songlist:
      continue

    cat_name = h2.get_text(strip=True)
    song_rows = songlist.find_all("div", class_="songRow")
    cat_data = {"cat": cat_name, "songs": []}
    for row in song_rows:
      title = row.find("div", class_="songTitle")
      artist = row.find("span", class_="artist")
      if not title or not artist:
        continue
      cat_data["songs"].append({
        "title": title.get_text(strip=True),
        "artist": artist.get_text(strip=True),
      })

    if cat_data["songs"]:
      categories.append(cat_data)

  return {"month": month, "year": year, "categories": categories}


async def chart_row_exists(year: int, month: int, song_id: int, placement: int, previous: int) -> bool:
  """Return whether an identical chart row is already present."""

  existing = await prisma.chart.find_first(
    where={
      "year": year,
      "month": month,
      "songId": song_id,
      "placement": placement,
      "previous": previous,
    }
  )
  return existing is not None


async def recommendation_row_exists(year: int, week: int, song_id: int, category: str, tag_names: Set[str]) -> bool:
  """Return whether an identical global recommendation row is already present."""

  where = {
    "year": year,
    "week": week,
    "songId": song_id,
    "username": None,
  }
  if category in tag_names:
    where["categoryT"] = category
  else:
    where["categoryD"] = category
  existing = await prisma.recommendation.find_first(where=where)
  return existing is not None


async def write_chart_checkpoint_rows(chart: dict) -> int:
  """Write one checkpointed chart period, skipping rows already in the DB."""

  created = 0
  for song in chart['songs']:
    print(f"Song: {song['title']}")
    print(f"Kuenstler: {song['artist']}")
    print(f"Position: {song['chart_position']}")
    print(f"Vorherige: {song.get('previous_position', -1)}")
    print(f"Score: {song['score']}")
    print(f"Votes: {song['votes']}")

    db_artist = await prisma.artist.find_first(where={'name': song['artist']})
    if db_artist is None:
      print(f"Skipping chart row; artist not found in DB: {song['artist']}")
      continue

    db_song = await prisma.song.find_first(where={'title': song['title'], 'artistId': db_artist.id})
    if db_song is None:
      print(f"Skipping chart row; song not found in DB: {song['artist']} - {song['title']}")
      continue

    previous = song.get('previous_position', -1)
    if await chart_row_exists(chart['year'], chart['month'], db_song.id, song['chart_position'], previous):
      print("Chart row already exists; skipping.")
      continue

    await prisma.chart.create(
      data={
        'year': chart['year'],
        'month': chart['month'],
        'song': {'connect': {'id': db_song.id}},
        'placement': song['chart_position'],
        'previous': previous,
      }
    )
    created += 1

  return created


async def write_recommendation_checkpoint_rows(recommendation: dict, tag_names: Set[str]) -> int:
  """Write one generated recommendation week, skipping rows already in the DB."""

  created = 0
  for category in recommendation["categories"]:
    for song in category["songs"]:
      artist_name = song["artist"].replace("\n", "").strip()
      title = song["title"].replace("\n", "").strip()

      db_artist = await prisma.artist.find_first(where={"name": artist_name})
      if not db_artist:
        print(f"Skipping recommendation row; artist not found in DB: {artist_name}")
        continue

      db_song = await prisma.song.find_first(where={"title": title, "artistId": db_artist.id})
      if not db_song:
        print(f"Skipping recommendation row; song not found in DB: {artist_name} - {title}")
        continue

      if await recommendation_row_exists(recommendation["year"], recommendation["week"], db_song.id, category["cat"], tag_names):
        print("Recommendation row already exists; skipping.")
        continue

      if category["cat"] in tag_names:
        await prisma.recommendation.create(
          data={
            "year": recommendation["year"],
            "week": recommendation["week"],
            "catTag": {"connect": {"tag": category["cat"]}},
            "song": {"connect": {"id": db_song.id}},
          }
        )
      else:
        await prisma.recommendation.create(
          data={
            "year": recommendation["year"],
            "week": recommendation["week"],
            "catDance": {"connect": {"name": category["cat"]}},
            "song": {"connect": {"id": db_song.id}},
          }
        )
      created += 1

  return created


async def get_charts():
  """Scrape weekly Tanzmusik charts with resumable checkpoints."""

  checkpoint = load_checkpoint("charts")
  checkpoint["version"] = 1
  scraped_weeks = _checkpoint_dict(checkpoint, "scraped_weeks")
  ranked_weeks = _checkpoint_dict(checkpoint, "ranked_weeks")
  written_weeks = _checkpoint_list(checkpoint, "written_weeks")

  all_charts = []
  for year, week in iter_chart_weeks(2020, 12, 2026, 8):
    key = _chart_week_key(year, week)
    if key in scraped_weeks:
      print(f"[Checkpoint] Reusing scraped chart {key}.")
      chart = scraped_weeks[key]
    else:
      chart = await scrape_chart_week(year, week)
      if chart is None:
        break
      scraped_weeks[key] = chart
      save_checkpoint("charts", checkpoint)
      print(f"[Checkpoint] Saved scraped chart {key}.")
    all_charts.append(chart)

  true_charts = []
  for chart in all_charts:
    key = _chart_week_key(int(chart['year']), int(chart['week']))
    if key in ranked_weeks:
      print(f"[Checkpoint] Reusing ranked chart {key}.")
      new_chart = ranked_weeks[key]
    else:
      dt = datetime.fromisocalendar(int(chart['year']), int(chart['week']), 1)
      new_chart = {
        "month": dt.month,
        "year": int(chart['year']),
        "source_week": int(chart['week']),
        "checkpoint_key": key,
        "songs": await order_songs_by_rank(chart['songs']),
      }
      ranked_weeks[key] = new_chart
      save_checkpoint("charts", checkpoint)
      print(f"[Checkpoint] Saved ranked chart {key}.")
    true_charts.append(new_chart)

  if not true_charts:
    print("No chart data available to write.")
    return

  true_charts = add_previous_placement(true_charts)

  for chart in true_charts:
    key = chart.get("checkpoint_key") or _chart_week_key(int(chart['year']), int(chart.get('source_week', 0)))
    if key in written_weeks:
      print(f"[Checkpoint] Chart {key} already written; skipping DB write.")
      continue

    print("------")
    print("Chart:")
    print(f"Woche: {chart.get('source_week', '?')}")
    print(f"Monat: {chart['month']}")
    print(f"Jahr: {chart['year']}")

    created = await write_chart_checkpoint_rows(chart)
    if key not in written_weeks:
      written_weeks.append(key)
    save_checkpoint("charts", checkpoint)

    print("------")
    print(f"Successfully added Chart {key} ({created} new row(s))")


async def get_recs():
  """Scrape and generate recommendations with resumable checkpoints."""

  checkpoint = load_checkpoint("recommendations")
  checkpoint["version"] = 1
  scraped_months = _checkpoint_dict(checkpoint, "scraped_months")
  generated_weeks = _checkpoint_dict(checkpoint, "generated_weeks")
  written_weeks = _checkpoint_list(checkpoint, "written_weeks")

  all_recs = []
  for year, month in iter_months(2020, 3, 2026, 2):
    key = _month_key(year, month)
    if key in scraped_months:
      print(f"[Checkpoint] Reusing scraped recommendation month {key}.")
      recommendation = scraped_months[key]
    else:
      recommendation = await scrape_recommendation_month(year, month)
      if recommendation is None:
        break
      scraped_months[key] = recommendation
      save_checkpoint("recommendations", checkpoint)
      print(f"[Checkpoint] Saved scraped recommendation month {key}.")
    all_recs.append(recommendation)

  tag_names = await get_all_tag_names()
  date = datetime(2020, 3, 2)
  new_recs = []
  all_types = ["Latein", "Walzer", "Swing", "Tango", "Foxtrott"]

  for recommendation in all_recs:
    week_key = _chart_week_key(date.isocalendar()[0], date.isocalendar()[1])
    if week_key in generated_weeks:
      print(f"[Checkpoint] Reusing generated recommendations {week_key}.")
      new_rec = generated_weeks[week_key]
    else:
      cats = await build_week_categories(
        date=date,
        all_types=all_types,
        base_dance_categories=recommendation.get("categories") or [],
      )
      cats = await get_cat_songs(cats, date, tag_names)
      new_rec = {"week": date.isocalendar()[1], "year": date.isocalendar()[0], "categories": cats}
      generated_weeks[week_key] = new_rec
      save_checkpoint("recommendations", checkpoint)
      print(f"[Checkpoint] Saved generated recommendations {week_key}.")
    new_recs.append(new_rec)

    for _ in range(3):
      date = date + timedelta(days=7)
      week_key = _chart_week_key(date.isocalendar()[0], date.isocalendar()[1])
      if week_key in generated_weeks:
        print(f"[Checkpoint] Reusing generated recommendations {week_key}.")
        week_rec = generated_weeks[week_key]
      else:
        cats = await build_week_categories(date=date, all_types=all_types, base_dance_categories=None)
        cats = await get_cat_songs(cats, date, tag_names)
        week_rec = {"week": date.isocalendar()[1], "year": date.isocalendar()[0], "categories": cats}
        generated_weeks[week_key] = week_rec
        save_checkpoint("recommendations", checkpoint)
        print(f"[Checkpoint] Saved generated recommendations {week_key}.")
      new_recs.append(week_rec)

    date = date + timedelta(days=7)

  for recommendation in new_recs:
    key = _chart_week_key(int(recommendation["year"]), int(recommendation["week"]))
    if key in written_weeks:
      print(f"[Checkpoint] Recommendations {key} already written; skipping DB write.")
      continue

    created = await write_recommendation_checkpoint_rows(recommendation, tag_names)
    if key not in written_weeks:
      written_weeks.append(key)
    save_checkpoint("recommendations", checkpoint)
    print(f"Successfully added recommendations {key} ({created} new row(s))")

prisma = Prisma()
shazam = Shazam(
  http_client=HTTPClient(
    retry_options=ExponentialRetry(
      attempts=12,
      max_timeout=204.8,
      statuses={500, 502, 503, 504, 429},
    ),
  ),
)

tag_list = ["Weihnachten", "Halloween", "Ostern", "Hochzeit", "Silvester", "Valentinstag", "Fasching", "Oktoberfest"]
season_list = ["11-12", "10", "4", "5-6", "12-1", "2", "2-3", "9-10"]

async def main():
  """Run the import workflow and always clean up external clients/DB handles."""

  args = parse_args()

  await prisma.connect()

  try:
    """ 
    await prisma.chart.delete_many()
    await prisma.recommendation.delete_many()
    await prisma.dancesong.delete_many()
    await prisma.songtag.delete_many()
    await prisma.song.delete_many()
    await prisma.tag.delete_many()
    await prisma.dance.delete_many()
    await prisma.artist.delete_many()

    await prisma.query_raw("SET FOREIGN_KEY_CHECKS = 0;")
    await prisma.query_raw("TRUNCATE TABLE artists;")
    await prisma.query_raw("TRUNCATE TABLE songs;")
    await prisma.query_raw("TRUNCATE TABLE tags;")
    await prisma.query_raw("TRUNCATE TABLE dances;")
    await prisma.query_raw("TRUNCATE TABLE dancesongs;")
    await prisma.query_raw("TRUNCATE TABLE songtags;")
    await prisma.query_raw("TRUNCATE TABLE charts;")
    await prisma.query_raw("TRUNCATE TABLE recommendations;")
    await prisma.query_raw("SET FOREIGN_KEY_CHECKS = 1;") 
    
    await get_tags()
    await get_dances()
    """
    
    songs_complete = await get_songs(
      args.last_artist,
      auto_resume=not args.no_auto_resume,
      only_artists=set(args.only_artists or []) or None,
      skip_existing=bool(args.skip_existing),
    )
    if not songs_complete:
      print("Skipping charts and recommendations because artist/song scraping did not complete.")
      return

    await get_charts()
    await get_recs()
  finally:
    close_tanzmusik_client()
    await prisma.disconnect()

if __name__ == '__main__':
  asyncio.run(main())
