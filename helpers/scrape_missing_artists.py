"""Scrape Tanzmusik artists that exist on the website but not in the database."""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from prisma import Prisma


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from helpers.check_scrape_completion import (  # noqa: E402
    ArtistLink,
    TanzmusikClient,
    norm_text,
    parse_artist_index,
    safe_print,
)


def parse_args() -> argparse.Namespace:
    """Parse options for finding and optionally scraping missing artists."""

    p = argparse.ArgumentParser(
        description=(
            "Compare the Tanzmusik artist index with the local artists table, "
            "then scrape only artists that are present on the website but missing in the database."
        )
    )
    p.add_argument("--dry-run", action="store_true", help="only print missing artists; do not scrape or write DB rows")
    p.add_argument("--limit", type=int, default=0, help="scrape at most this many missing artists")
    p.add_argument(
        "--artist",
        action="append",
        default=[],
        help="only consider this artist name; can be passed multiple times",
    )
    p.add_argument("--timeout", type=float, default=90.0, help="Tanzmusik request timeout in seconds")
    p.add_argument("--connect-timeout", type=float, default=30.0, help="Tanzmusik connect timeout in seconds")
    p.add_argument("--attempts", type=int, default=6, help="attempts per Tanzmusik page before failing")
    return p.parse_args()


async def load_db_artist_names(prisma: Prisma) -> dict[str, str]:
    """Return normalized artist name -> stored artist name from the database."""

    rows = await prisma.artist.find_many()
    names: dict[str, str] = {}
    for artist in rows:
        normalized = norm_text(getattr(artist, "name", ""))
        if normalized and normalized not in names:
            names[normalized] = artist.name
    return names


def find_missing_artists(
    website_artists: list[ArtistLink],
    db_artist_names: dict[str, str],
    requested_artists: list[str],
) -> list[ArtistLink]:
    """Return website artists whose normalized names are absent from the DB."""

    requested = {norm_text(name) for name in requested_artists if norm_text(name)}
    missing: list[ArtistLink] = []
    seen: set[str] = set()

    for artist in website_artists:
        normalized = norm_text(artist.name)
        if not normalized or normalized in seen:
            continue
        if requested and normalized not in requested:
            continue
        seen.add(normalized)
        if normalized not in db_artist_names:
            missing.append(artist)

    return missing


def print_missing_artists(missing_artists: list[ArtistLink]) -> None:
    """Print a compact missing-artist report."""

    safe_print(f"Missing website artist(s) not present in DB: {len(missing_artists)}")
    for artist in missing_artists:
        safe_print(f"- {artist.name} ({artist.url})")


async def scrape_missing_artists(missing_artists: list[ArtistLink]) -> bool:
    """Run the existing importer against only the missing artist names."""

    import BasicData  # noqa: PLC0415

    await BasicData.prisma.connect()
    try:
        return await BasicData.get_songs(
            auto_resume=False,
            only_artists={artist.name for artist in missing_artists},
        )
    finally:
        BasicData.close_tanzmusik_client()
        await BasicData.prisma.disconnect()


async def main() -> None:
    """Compare website/DB artists and scrape missing ones when requested."""

    args = parse_args()
    prisma = Prisma()
    client = TanzmusikClient(
        timeout=float(args.timeout),
        connect_timeout=float(args.connect_timeout),
        attempts=int(args.attempts),
    )

    await prisma.connect()
    try:
        db_artist_names = await load_db_artist_names(prisma)
    finally:
        await prisma.disconnect()

    try:
        website_artists = parse_artist_index(client)
    finally:
        client.close()

    missing_artists = find_missing_artists(website_artists, db_artist_names, args.artist)
    if args.limit:
        missing_artists = missing_artists[: int(args.limit)]

    print_missing_artists(missing_artists)

    if not missing_artists:
        safe_print("Nothing to scrape.")
        return

    if args.dry_run:
        safe_print("Dry run complete; no database writes were made.")
        return

    success = await scrape_missing_artists(missing_artists)
    if not success:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
