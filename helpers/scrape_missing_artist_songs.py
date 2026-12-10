"""Compare DB artist song counts with Tanzmusik and scrape missing songs."""

from __future__ import annotations

import argparse
import asyncio
import sys
from dataclasses import dataclass
from pathlib import Path

from prisma import Prisma


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from helpers.check_scrape_completion import (  # noqa: E402
    ArtistLink,
    SongRef,
    TanzmusikClient,
    norm_text,
    parse_artist_index,
    parse_artist_songs,
    safe_print,
)


@dataclass
class DbArtist:
    """Database artist name plus its current song count."""

    name: str
    song_count: int


@dataclass
class ArtistComparison:
    """Website/DB comparison result for one artist page."""

    artist: ArtistLink
    db_count: int
    website_count: int
    missing_songs: list[SongRef]
    existed_in_db: bool


def parse_args() -> argparse.Namespace:
    """Parse CLI options for the catch-up scraper."""

    p = argparse.ArgumentParser(
        description=(
            "Compare songs per artist in the local DB with Tanzmusik artist pages, "
            "then scrape only artists that have website songs missing from the DB."
        )
    )
    p.add_argument("--dry-run", action="store_true", help="print the report but do not write DB rows")
    p.add_argument("--limit-artists", type=int, default=0, help="inspect at most this many artist pages")
    p.add_argument("--limit-scrape", type=int, default=0, help="scrape at most this many artist pages")
    p.add_argument(
        "--artist",
        action="append",
        default=[],
        help="only inspect this DB artist name; can be passed multiple times",
    )
    p.add_argument(
        "--include-new-artists",
        action="store_true",
        help="also scrape Tanzmusik artists that do not exist in the DB yet",
    )
    p.add_argument("--timeout", type=float, default=90.0, help="Tanzmusik request timeout in seconds")
    p.add_argument("--connect-timeout", type=float, default=30.0, help="Tanzmusik connect timeout in seconds")
    p.add_argument("--attempts", type=int, default=6, help="attempts per Tanzmusik page before failing")
    return p.parse_args()


async def load_db_catalog(prisma: Prisma) -> tuple[dict[str, DbArtist], set[tuple[str, str]]]:
    """Load DB artists, song counts, and normalized song identity keys."""

    artists = await prisma.artist.find_many()
    songs = await prisma.song.find_many(include={"artist": True})

    by_artist: dict[str, DbArtist] = {}
    for artist in artists:
        key = norm_text(getattr(artist, "name", ""))
        if key and key not in by_artist:
            by_artist[key] = DbArtist(name=artist.name, song_count=0)

    song_keys: set[tuple[str, str]] = set()
    for song in songs:
        artist_name = song.artist.name if getattr(song, "artist", None) else ""
        artist_key = norm_text(artist_name)
        song_keys.add((norm_text(song.title), artist_key))
        if artist_key in by_artist:
            by_artist[artist_key].song_count += 1

    return by_artist, song_keys


def prioritized_artist_links(
    website_artists: list[ArtistLink],
    db_artists: dict[str, DbArtist],
    requested_artists: list[str],
    include_new_artists: bool,
) -> list[tuple[ArtistLink, DbArtist | None]]:
    """Return website artists to inspect, with zero-song DB artists first."""

    requested = {norm_text(name) for name in requested_artists if norm_text(name)}
    pairs: list[tuple[ArtistLink, DbArtist | None]] = []
    seen: set[str] = set()

    for artist in website_artists:
        key = norm_text(artist.name)
        if not key or key in seen:
            continue
        seen.add(key)
        if requested and key not in requested:
            continue

        db_artist = db_artists.get(key)
        if db_artist is not None:
            pairs.append((artist, db_artist))
        elif include_new_artists:
            pairs.append((artist, None))

    pairs.sort(key=lambda pair: (0 if pair[1] is not None and pair[1].song_count == 0 else 1, pair[0].name.lower()))
    return pairs


def db_artists_missing_from_website(
    db_artists: dict[str, DbArtist],
    website_artists: list[ArtistLink],
    requested_artists: list[str],
) -> list[DbArtist]:
    """Find DB artists that cannot be matched to the Tanzmusik artist index."""

    requested = {norm_text(name) for name in requested_artists if norm_text(name)}
    website_names = {norm_text(artist.name) for artist in website_artists}
    missing: list[DbArtist] = []
    for key, artist in db_artists.items():
        if requested and key not in requested:
            continue
        if key not in website_names:
            missing.append(artist)
    return sorted(missing, key=lambda artist: (artist.song_count != 0, artist.name.lower()))


def compare_artist(
    artist_link: ArtistLink,
    db_artist: DbArtist | None,
    website_songs: list[SongRef],
    db_song_keys: set[tuple[str, str]],
) -> ArtistComparison:
    """Compare one Tanzmusik artist page against normalized DB song keys."""

    missing_songs: list[SongRef] = []
    seen_missing: set[tuple[str, str]] = set()
    for song in website_songs:
        key = (norm_text(song.title), norm_text(song.artist))
        if key in db_song_keys or key in seen_missing:
            continue
        seen_missing.add(key)
        missing_songs.append(song)

    return ArtistComparison(
        artist=artist_link,
        db_count=db_artist.song_count if db_artist is not None else 0,
        website_count=len(website_songs),
        missing_songs=missing_songs,
        existed_in_db=db_artist is not None,
    )


def print_report(comparisons: list[ArtistComparison], missing_db_artists: list[DbArtist]) -> None:
    """Print count mismatches and missing songs in a compact report."""

    needs_scrape = [comparison for comparison in comparisons if comparison.missing_songs]
    zero_song_checked = [
        comparison
        for comparison in comparisons
        if comparison.existed_in_db and comparison.db_count == 0
    ]

    safe_print(f"Checked artist page(s): {len(comparisons)}")
    safe_print(f"DB zero-song artist page(s) checked first: {len(zero_song_checked)}")
    safe_print(f"Artist page(s) with missing DB songs: {len(needs_scrape)}")

    if missing_db_artists:
        safe_print("\nDB artist(s) not found on Tanzmusik index:")
        for artist in missing_db_artists:
            marker = "ZERO SONGS" if artist.song_count == 0 else f"{artist.song_count} DB song(s)"
            safe_print(f"- {artist.name} ({marker})")

    if not needs_scrape:
        return

    safe_print("\nMissing songs by artist:")
    for comparison in needs_scrape:
        safe_print(
            f"- {comparison.artist.name}: DB {comparison.db_count}, website {comparison.website_count}, "
            f"missing {len(comparison.missing_songs)}"
        )
        for song in comparison.missing_songs[:8]:
            safe_print(f"  - {song.artist} - {song.title}")
        if len(comparison.missing_songs) > 8:
            safe_print(f"  - ... +{len(comparison.missing_songs) - 8} more")


async def scrape_artist_pages(comparisons: list[ArtistComparison]) -> bool:
    """Use the existing importer, with duplicate skipping, for needed artists."""

    import BasicData  # noqa: PLC0415

    artist_names = {comparison.artist.name for comparison in comparisons if comparison.missing_songs}
    if not artist_names:
        return True

    await BasicData.prisma.connect()
    try:
        return await BasicData.get_songs(
            auto_resume=False,
            only_artists=artist_names,
            skip_existing=True,
        )
    finally:
        BasicData.close_tanzmusik_client()
        await BasicData.prisma.disconnect()


async def main() -> None:
    """Run the website/DB comparison and optionally scrape missing songs."""

    args = parse_args()
    prisma = Prisma()
    client = TanzmusikClient(
        timeout=float(args.timeout),
        connect_timeout=float(args.connect_timeout),
        attempts=int(args.attempts),
    )

    await prisma.connect()
    try:
        db_artists, db_song_keys = await load_db_catalog(prisma)
    finally:
        await prisma.disconnect()

    try:
        website_artists = parse_artist_index(client)
        missing_db_artists = db_artists_missing_from_website(db_artists, website_artists, args.artist)
        to_check = prioritized_artist_links(
            website_artists,
            db_artists,
            args.artist,
            bool(args.include_new_artists),
        )
        if args.limit_artists:
            to_check = to_check[: int(args.limit_artists)]

        comparisons: list[ArtistComparison] = []
        for idx, (artist_link, db_artist) in enumerate(to_check, start=1):
            label = "new artist" if db_artist is None else f"{db_artist.song_count} DB song(s)"
            safe_print(f"[{idx}/{len(to_check)}] Checking {artist_link.name} ({label})")
            website_songs = parse_artist_songs(client, artist_link.url)
            comparisons.append(compare_artist(artist_link, db_artist, website_songs, db_song_keys))
    finally:
        client.close()

    print_report(comparisons, missing_db_artists)

    to_scrape = [comparison for comparison in comparisons if comparison.missing_songs]
    if args.limit_scrape:
        to_scrape = to_scrape[: int(args.limit_scrape)]

    if not to_scrape:
        safe_print("\nNothing to scrape.")
        return

    if args.dry_run:
        safe_print("\nDry run complete; no database writes were made.")
        return

    safe_print(f"\nScraping missing songs for {len(to_scrape)} artist page(s).")
    success = await scrape_artist_pages(to_scrape)
    if not success:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
