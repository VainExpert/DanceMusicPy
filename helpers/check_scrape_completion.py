"""Read-only checks that compare scraped database content with Tanzmusik pages."""

from __future__ import annotations

import argparse
import asyncio
import re
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import httpx
from bs4 import BeautifulSoup
from prisma import Prisma


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


TANZMUSIK_BASE = "https://www.tanzmusik-online.de"
TANZMUSIK_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "de-DE,de;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip, deflate",
    "Upgrade-Insecure-Requests": "1",
}


@dataclass(frozen=True)
class ArtistLink:
    """Artist name and absolute Tanzmusik URL from the site index."""

    name: str
    url: str


@dataclass(frozen=True)
class SongRef:
    """Minimal song identity used to compare website rows with DB rows."""

    title: str
    artist: str


@dataclass
class CheckResult:
    """Result bundle for one verification group."""

    name: str
    ok: bool
    issues: list[str]


def parse_args() -> argparse.Namespace:
    """Parse CLI options that scope post-scrape verification."""

    p = argparse.ArgumentParser(
        description="Read-only post-scrape completion checks for Tanzmusik artists, charts, and recommendations."
    )
    p.add_argument(
        "--only",
        choices=["all", "artists", "charts", "recommendations"],
        default="all",
        help="Run only one check group.",
    )
    p.add_argument("--limit-artists", type=int, default=0, help="Only inspect this many zero-song artists.")
    p.add_argument("--chart-start", default="2020-W12", help="First ISO week to check, e.g. 2020-W12.")
    p.add_argument(
        "--chart-end-exclusive",
        default="2026-W08",
        help="Stop before this ISO week. Default matches BasicData.get_charts.",
    )
    p.add_argument("--rec-start", default="2020-03", help="First recommendation month, YYYY-MM.")
    p.add_argument("--rec-end", default="2026-02", help="Last recommendation month, YYYY-MM.")
    p.add_argument(
        "--expected-recommendation-rows",
        type=int,
        default=9,
        help="Minimum global recommendation rows expected per generated week.",
    )
    p.add_argument("--timeout", type=float, default=90.0, help="Tanzmusik request timeout in seconds.")
    p.add_argument("--connect-timeout", type=float, default=30.0, help="Tanzmusik connect timeout in seconds.")
    p.add_argument("--attempts", type=int, default=6, help="Attempts per Tanzmusik page before failing.")
    return p.parse_args()


def norm_text(value: str | None) -> str:
    """Normalize song and artist names for tolerant website/DB comparison."""

    if not value:
        return ""
    value = value.lower().strip()
    value = value.replace("’", "'").replace("`", "'")
    value = re.sub(r"[^a-z0-9äöüß]+", " ", value)
    return " ".join(value.split())


def row_get(row: Any, key: str, default: Any = None) -> Any:
    """Read a field from either a raw-SQL dict row or a Prisma object row."""

    if isinstance(row, dict):
        return row.get(key, default)
    return getattr(row, key, default)


def row_int(row: Any, key: str, default: int = 0) -> int:
    """Read and coerce a row field to int, falling back on bad values."""

    try:
        return int(row_get(row, key, default) or default)
    except Exception:
        return default


def safe_print(value: str = "") -> None:
    """Print text even on consoles with limited Unicode support."""

    try:
        print(value)
    except UnicodeEncodeError:
        encoding = sys.stdout.encoding or "utf-8"
        print(value.encode(encoding, errors="replace").decode(encoding, errors="replace"))


def parse_year_week(value: str) -> tuple[int, int]:
    """Parse ISO week strings like ``2020-W12``."""

    m = re.fullmatch(r"(\d{4})-?W(\d{1,2})", value.strip(), flags=re.IGNORECASE)
    if not m:
        raise argparse.ArgumentTypeError(f"Expected ISO week like 2020-W12, got {value!r}")
    return int(m.group(1)), int(m.group(2))


def iter_iso_weeks(start: str, end_exclusive: str) -> list[tuple[int, int]]:
    """List ISO weeks from start up to, but not including, end."""

    year, week = parse_year_week(start)
    end_year, end_week = parse_year_week(end_exclusive)
    out: list[tuple[int, int]] = []
    while (year, week) != (end_year, end_week):
        out.append((year, week))
        monday = datetime.fromisocalendar(year, week, 1).date() + timedelta(days=7)
        iso = monday.isocalendar()
        year, week = int(iso.year), int(iso.week)
    return out


def iter_months(start: str, end: str) -> list[tuple[int, int]]:
    """List calendar months inclusively from ``YYYY-MM`` to ``YYYY-MM``."""

    sy, sm = [int(x) for x in start.split("-", 1)]
    ey, em = [int(x) for x in end.split("-", 1)]
    out: list[tuple[int, int]] = []
    year, month = sy, sm
    while (year, month) <= (ey, em):
        out.append((year, month))
        month += 1
        if month == 13:
            month = 1
            year += 1
    return out


class TanzmusikClient:
    """Small retrying HTTP client tuned for Tanzmusik page checks."""

    def __init__(self, timeout: float, connect_timeout: float, attempts: int) -> None:
        """Create an HTTP client and remember retry settings."""

        self.timeout = timeout
        self.connect_timeout = connect_timeout
        self.attempts = max(1, attempts)
        self._client = self._new_client()

    def _new_client(self) -> httpx.Client:
        """Build a fresh httpx client with the Tanzmusik headers."""

        return httpx.Client(
            headers=TANZMUSIK_HEADERS,
            timeout=httpx.Timeout(self.timeout, connect=self.connect_timeout),
            follow_redirects=True,
            verify=False,
            trust_env=False,
        )

    def reset(self) -> None:
        """Recycle the underlying HTTP connection pool after a retryable error."""

        self.close()
        self._client = self._new_client()

    def _retry_wait(self, attempt: int) -> float:
        """Return the linear backoff delay for the next request attempt."""

        return min(3.0 * attempt, 30.0) + 0.5

    def close(self) -> None:
        """Close the underlying HTTP client."""

        self._client.close()

    def get(self, url: str, attempts: int | None = None) -> httpx.Response:
        """Fetch a URL with retries for transient Tanzmusik failures."""

        attempts = attempts or self.attempts
        last_error: Exception | None = None
        for attempt in range(1, attempts + 1):
            try:
                response = self._client.get(url)
                if response.status_code in (429, 500, 502, 503, 504) and attempt < attempts:
                    wait_s = self._retry_wait(attempt)
                    safe_print(f"[Tanzmusik] HTTP {response.status_code}; refreshing in {wait_s:.1f}s: {url}")
                    self.reset()
                    time.sleep(wait_s)
                    continue
                return response
            except (httpx.TimeoutException, httpx.TransportError) as e:
                last_error = e
                if attempt == attempts:
                    break
                wait_s = self._retry_wait(attempt)
                safe_print(
                    f"[Tanzmusik] Timeout/transport error; refreshing client in {wait_s:.1f}s ({attempt}/{attempts}): {url} [{type(e).__name__}]"
                )
                self.reset()
                time.sleep(wait_s)
        raise RuntimeError(f"Tanzmusik request failed after {attempts} attempts: {url}") from last_error

def parse_artist_index(client: TanzmusikClient) -> list[ArtistLink]:
    """Scrape the Tanzmusik artist index into absolute artist links."""

    url = f"{TANZMUSIK_BASE}/music"
    response = client.get(url)
    response.raise_for_status()
    soup = BeautifulSoup(response.content, "html.parser")
    links: list[ArtistLink] = []
    for div in soup.find_all("div", class_="col-lg-3 col-md-4 col-sm-6 col-xs-offset-1 col-xs-12"):
        a = div.find("a")
        if not a or not a.get("href"):
            continue
        name = a.get_text(strip=True)
        if not name:
            continue
        links.append(ArtistLink(name=name, url=urljoin(url, a["href"])))
    return links


def parse_artist_songs(client: TanzmusikClient, artist_url: str) -> list[SongRef]:
    """Scrape all paginated song rows for one Tanzmusik artist page."""

    response = client.get(artist_url)
    response.raise_for_status()
    soup = BeautifulSoup(response.content, "html.parser")
    pages = 1
    for div in soup.find_all("div", class_="pull-right"):
        text = div.get_text(" ", strip=True)
        if "Seite" in text and "/" in text:
            try:
                pages = int(text.rsplit("/", 1)[1].strip())
            except ValueError:
                pages = 1
            break

    songs: list[SongRef] = []
    for page_idx in range(1, pages + 1):
        page_url = f"{artist_url}?page={page_idx}"
        page = client.get(page_url)
        page.raise_for_status()
        page_soup = BeautifulSoup(page.content, "html.parser")
        for row in page_soup.find_all("div", class_="songRow"):
            title_tag = row.find("div", class_="songTitle")
            artist_tag = row.find("span", class_="artist")
            title = title_tag.get_text(strip=True) if title_tag else ""
            artist = artist_tag.get_text(strip=True) if artist_tag else ""
            if title and artist:
                songs.append(SongRef(title=title, artist=artist))
    return songs


def parse_chart_songs(client: TanzmusikClient, year: int, week: int) -> list[SongRef]:
    """Scrape the songs listed on one Tanzmusik weekly chart page."""

    url = f"{TANZMUSIK_BASE}/charts/{year}{week:02d}"
    response = client.get(url)
    response.raise_for_status()
    soup = BeautifulSoup(response.content, "html.parser")
    songs: list[SongRef] = []
    for row in soup.find_all("div", class_="row songRow visibleTrigger"):
        title_tag = row.find("div", class_="songTitle")
        artist_tag = row.find("span", class_="artist")
        title = title_tag.get_text(strip=True) if title_tag else ""
        artist = artist_tag.get_text(strip=True) if artist_tag else ""
        if title and artist:
            songs.append(SongRef(title=title, artist=artist))
    return songs


def parse_recommendation_categories(client: TanzmusikClient, year: int, month: int) -> list[dict[str, Any]]:
    """Scrape recommendation categories and songs for one calendar month."""

    url = f"{TANZMUSIK_BASE}/recommendation/{year}-{month:02d}"
    response = client.get(url)
    response.raise_for_status()
    soup = BeautifulSoup(response.content, "html.parser")
    categories: list[dict[str, Any]] = []
    for h2 in soup.find_all("h2"):
        songlist = h2.find_next_sibling("div", class_="songlist")
        if not songlist:
            continue
        songs: list[SongRef] = []
        for row in songlist.find_all("div", class_="songRow"):
            title = row.find("div", class_="songTitle")
            artist = row.find("span", class_="artist")
            if title and artist:
                songs.append(SongRef(title=title.get_text(strip=True), artist=artist.get_text(strip=True)))
        if songs:
            categories.append({"name": h2.get_text(strip=True), "songs": songs})
    return categories


async def load_db_song_lookup(prisma: Prisma) -> dict[tuple[str, str], int]:
    """Load normalized ``(title, artist)`` keys for all database songs."""

    rows = await prisma.song.find_many(include={"artist": True})
    lookup: dict[tuple[str, str], int] = {}
    for song in rows:
        artist_name = song.artist.name if getattr(song, "artist", None) else ""
        lookup[(norm_text(song.title), norm_text(artist_name))] = int(song.id)
    return lookup


async def check_artists(prisma: Prisma, client: TanzmusikClient, limit: int) -> CheckResult:
    """Find artists with no DB songs that still have songs on Tanzmusik."""

    rows = await prisma.query_raw(
        "SELECT a.id, a.name, COUNT(s.id) AS song_count "
        "FROM artists a LEFT JOIN songs s ON s.artist_id = a.id "
        "GROUP BY a.id, a.name ORDER BY a.name"
    )
    zero_song_artists = [r for r in rows or [] if int(row_get(r, "song_count", 0) or 0) == 0]
    if limit:
        zero_song_artists = zero_song_artists[:limit]

    artist_links = parse_artist_index(client)
    by_name = {norm_text(a.name): a for a in artist_links}
    issues: list[str] = []

    for artist in zero_song_artists:
        name = str(row_get(artist, "name", ""))
        link = by_name.get(norm_text(name))
        if not link:
            issues.append(f"Artist has no DB songs and was not found on Tanzmusik index: {name}")
            continue
        website_songs = parse_artist_songs(client, link.url)
        if website_songs:
            issues.append(
                f"Artist has no DB songs but Tanzmusik has {len(website_songs)} song(s): {name} ({link.url})"
            )

    return CheckResult(
        name="artists",
        ok=not issues,
        issues=issues,
    )


async def check_charts(prisma: Prisma, client: TanzmusikClient, start: str, end_exclusive: str) -> CheckResult:
    """Compare Tanzmusik chart references with stored songs and chart rows."""

    song_lookup = await load_db_song_lookup(prisma)
    expected_by_month: dict[tuple[int, int], list[SongRef]] = defaultdict(list)
    issues: list[str] = []

    for year, week in iter_iso_weeks(start, end_exclusive):
        chart_songs = parse_chart_songs(client, year, week)
        month_date = datetime.fromisocalendar(year, week, 1)
        key = (month_date.year, month_date.month)
        expected_by_month[key].extend(chart_songs)
        for song in chart_songs:
            if (norm_text(song.title), norm_text(song.artist)) not in song_lookup:
                issues.append(f"Chart {year}-W{week:02d} references missing DB song: {song.artist} - {song.title}")

    for (year, month), expected_songs in sorted(expected_by_month.items()):
        db_count_rows = await prisma.query_raw(
            f"SELECT COUNT(*) AS count FROM charts WHERE year = {int(year)} AND month = {int(month)}"
        )
        db_count = row_int((db_count_rows or [{}])[0], "count")
        if db_count < len(expected_songs):
            issues.append(
                f"Chart {year}-{month:02d} has {db_count} DB row(s), expected at least {len(expected_songs)} from Tanzmusik weeks."
            )
        db_song_rows = await prisma.query_raw(
            f"SELECT song_id AS songId FROM charts WHERE year = {int(year)} AND month = {int(month)}"
        )
        db_song_ids = {row_int(r, "songId") for r in db_song_rows or []}
        missing_pairs: list[str] = []
        for song in expected_songs:
            song_id = song_lookup.get((norm_text(song.title), norm_text(song.artist)))
            if song_id is not None and song_id not in db_song_ids:
                missing_pairs.append(f"{song.artist} - {song.title}")
        if missing_pairs:
            preview = "; ".join(missing_pairs[:5])
            suffix = "" if len(missing_pairs) <= 5 else f"; ... +{len(missing_pairs) - 5} more"
            issues.append(f"Chart {year}-{month:02d} is missing DB chart entries for: {preview}{suffix}")

    return CheckResult(name="charts", ok=not issues, issues=issues)


async def check_recommendations(
    prisma: Prisma,
    client: TanzmusikClient,
    start: str,
    end: str,
    expected_rows: int,
) -> CheckResult:
    """Compare Tanzmusik monthly recommendations with generated DB rows."""

    issues: list[str] = []
    song_lookup = await load_db_song_lookup(prisma)
    rec_date = datetime(2020, 3, 2)

    for year, month in iter_months(start, end):
        categories = parse_recommendation_categories(client, year, month)
        if not categories:
            issues.append(f"Recommendation page has no parsed categories: {year}-{month:02d}")

        for category in categories:
            for song in category["songs"]:
                if (norm_text(song.title), norm_text(song.artist)) not in song_lookup:
                    issues.append(
                        f"Recommendation {year}-{month:02d} references missing DB song: {song.artist} - {song.title}"
                    )

        generated_weeks: list[tuple[int, int]] = []
        generated_weeks.append((int(rec_date.isocalendar().year), int(rec_date.isocalendar().week)))
        for _ in range(3):
            rec_date = rec_date + timedelta(days=7)
            generated_weeks.append((int(rec_date.isocalendar().year), int(rec_date.isocalendar().week)))
        rec_date = rec_date + timedelta(days=7)

        for rec_year, rec_week in generated_weeks:
            rows = await prisma.query_raw(
                "SELECT COUNT(*) AS count FROM recommendations "
                f"WHERE year = {int(rec_year)} AND week = {int(rec_week)} AND username IS NULL"
            )
            row_count = row_int((rows or [{}])[0], "count")
            if row_count < expected_rows:
                issues.append(
                    f"Global recommendations {rec_year}-W{rec_week:02d} have {row_count} DB row(s), expected at least {expected_rows}."
                )

    return CheckResult(name="recommendations", ok=not issues, issues=issues)


def print_result(result: CheckResult) -> None:
    """Print one check result in a compact CLI-friendly format."""

    marker = "OK" if result.ok else "FAILED"
    safe_print(f"\n[{marker}] {result.name}")
    if not result.issues:
        return
    for issue in result.issues:
        safe_print(f"- {issue}")


async def main() -> None:
    """Run selected completion checks and exit nonzero on any failure."""

    args = parse_args()
    prisma = Prisma()
    client = TanzmusikClient(
        timeout=float(args.timeout),
        connect_timeout=float(args.connect_timeout),
        attempts=int(args.attempts),
    )
    results: list[CheckResult] = []

    await prisma.connect()
    try:
        if args.only in ("all", "artists"):
            results.append(await check_artists(prisma, client, int(args.limit_artists)))
        if args.only in ("all", "charts"):
            results.append(await check_charts(prisma, client, args.chart_start, args.chart_end_exclusive))
        if args.only in ("all", "recommendations"):
            results.append(
                await check_recommendations(
                    prisma,
                    client,
                    args.rec_start,
                    args.rec_end,
                    int(args.expected_recommendation_rows),
                )
            )
    finally:
        client.close()
        await prisma.disconnect()

    for result in results:
        print_result(result)

    if any(not r.ok for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
