"""Independent retention command; never deletes accounts, preferences or votes."""
import asyncio
import argparse
from datetime import datetime, timedelta, timezone
import fnmatch
import json
import os
from pathlib import Path
import tempfile

BATCH_SIZE = 10000


async def purge_database(db, cutoff, batch_size=BATCH_SIZE):
    """Drain every expired batch, serializing profile invalidation with user edits."""
    from service.db import invalidate, lock_user
    removed = {"history": 0, "legacyHistory": 0, "jobRuns": 0}
    while True:
        owners = await db.query_raw(
            "SELECT DISTINCT userId FROM song_interactions WHERE occurredAt<=? LIMIT ?", cutoff, batch_size)
        if not owners:
            break
        for owner in owners:
            async with db.tx(timeout=timedelta(seconds=30)) as tx:
                user = await lock_user(tx, owner["userId"])
                if not user:
                    continue
                # Commit each bounded batch; the outer loop drains any backlog.
                changed = await tx.execute_raw(
                    "DELETE FROM song_interactions WHERE userId=? AND occurredAt<=? LIMIT ?",
                    user["id"], cutoff, batch_size)
                if changed:
                    await invalidate(tx, user["id"], user["username"])
                    removed["history"] += changed
    # Table/column names are fixed here, never user-supplied SQL identifiers.
    for table, column, key in (("logentries", "time", "legacyHistory"), ("job_runs", "startedAt", "jobRuns")):
        while True:
            count = await db.execute_raw(f"DELETE FROM {table} WHERE {column}<=? LIMIT ?", cutoff, batch_size)
            removed[key] += count
            if count < batch_size:
                break
    return removed


def safe_root(path):
    root = Path(path).resolve(strict=True)
    if not root.is_dir() or root == Path(root.anchor) or root == Path.home().resolve():
        raise ValueError('Retention requires an explicitly configured data directory, not a filesystem root or home')
    return root


def purge_files(path, cutoff, patterns):
    """Unlink only expired matching files inside the named root; never follow links."""
    if not Path(path).exists():
        return 0
    root, removed = safe_root(path), 0
    for directory, dirs, files in os.walk(root, followlinks=False):
        dirs[:] = [name for name in dirs if not (Path(directory) / name).is_symlink()
                   and not (Path(directory) / name).is_junction()]
        for name in files:
            target = Path(directory) / name
            if target.is_symlink() or not any(fnmatch.fnmatch(name, p) for p in patterns):
                continue
            resolved = target.resolve(strict=True)
            if not resolved.is_relative_to(root) or not resolved.is_file():
                continue
            expires_from = resolved.stat().st_mtime
            # Preserve backup creation time even after copying to a different directory.
            if name.startswith('dancemusic-') and name.endswith('.sql.gz.age'):
                try:
                    created = datetime.strptime(name[11:-11], '%Y%m%dT%H%M%SZ').replace(tzinfo=timezone.utc)
                    expires_from = min(expires_from, created.timestamp())
                except ValueError:
                    pass
            if expires_from <= cutoff.timestamp():
                resolved.unlink()
                removed += 1
    return removed


def prune_legacy_manifest(path, cutoff):
    """The old append-only manifest needs per-record expiry, not just file rotation."""
    target = Path(path)
    if not target.exists() or target.is_symlink():
        return
    root = safe_root(target.parent)
    target.resolve(strict=True).relative_to(root)
    fd, temporary = tempfile.mkstemp(prefix='.retention-', dir=root)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as output, target.open(encoding='utf-8') as source:
            for line in source:
                try:
                    record = json.loads(line)
                    started = datetime.fromisoformat(record['startedAt'].replace('Z', '+00:00'))
                    if started.tzinfo is not None and started > cutoff:
                        output.write(json.dumps(record, ensure_ascii=False) + '\n')
                except (ValueError, KeyError, TypeError, AttributeError):
                    continue
        Path(temporary).replace(target)
    finally:
        Path(temporary).unlink(missing_ok=True)


def sweep_files(cutoff):
    output = Path(os.getenv('JOB_OUTPUT_DIR', 'outputs/jobs'))
    prune_legacy_manifest(output / 'runs.jsonl', cutoff)
    files = purge_files(output, cutoff, ('*.log', '*.jsonl'))
    # Backup retention is always 30 days, independently of shorter history settings.
    backup_cutoff = datetime.now(timezone.utc) - timedelta(days=30)
    backups = purge_files(os.getenv('BACKUP_DIR', 'deploy/backups'), backup_cutoff, ('*.sql.gz.age',))
    server_logs = 0
    if os.getenv('SERVER_LOG_DIR'):
        server_logs = purge_files(os.environ['SERVER_LOG_DIR'], cutoff, ('application.log.*',))
    return {'jobLogFiles': files, 'backups': backups, 'serverLogFiles': server_logs}


async def run():
    from prisma import Prisma
    from service.config import Settings
    from service.domain import utcnow
    settings = Settings.from_env()
    cutoff = utcnow() - timedelta(days=settings.history_days)
    files = sweep_files(cutoff)
    db = Prisma(datasource={'url': settings.database_url})
    await db.connect()
    try:
        counts = await purge_database(db, cutoff)
    finally:
        await db.disconnect()
    print(json.dumps({**counts, **files}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--files-only', action='store_true', help='Host backup cleanup, independent of database availability')
    args = parser.parse_args()
    if args.files_only:
        print(json.dumps(sweep_files(datetime.now(timezone.utc) - timedelta(days=30))))
    else:
        asyncio.run(run())
