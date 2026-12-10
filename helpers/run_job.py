"""Observable one-shot commands invoked by the single systemd timer owner."""
import argparse
import asyncio
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from uuid import uuid4
from prisma import Prisma
from .common import BERLIN
from service.domain import utcnow, stamp

COMMANDS = {
    "monthly": ["helpers.generate_monthly_charts"],
    "global": ["helpers.generate_weekly_recommendations"],
    "personal": ["helpers.generate_user_weekly_recommendations", "--all-users", "--max-users", "10000", "--force"],
    "dirty": ["helpers.generate_user_weekly_recommendations", "--all-users", "--dirty-only", "--max-users", "200"],
    "retention": ["helpers.retention"],
}


async def run(name, extra):
    db = Prisma(datasource={"url": os.environ["DATABASE_URL"]})
    await db.connect()
    run_id, now = str(uuid4()), utcnow()
    output = Path(os.getenv("JOB_OUTPUT_DIR", "outputs/jobs"))
    output.mkdir(parents=True, exist_ok=True)
    try:
        await db.jobrun.create(data={"id": run_id, "job": name, "status": "running", "startedAt": now})
        if name in ("personal", "dirty"):
            y, w, _ = datetime.now(BERLIN).date().isocalendar()
            if not await db.generation.find_unique(where={"kind_period_scopeKey": {"kind": "weekly", "period": f"{y}-W{w:02d}", "scopeKey": "global"}}):
                raise RuntimeError("Current-week global publication must succeed first")
        with (output / f"{run_id}.log").open("wb") as log:
            process = await asyncio.create_subprocess_exec(sys.executable, "-m", *COMMANDS[name], *extra, stdout=log, stderr=log)
            try:
                code = await asyncio.wait_for(process.wait(), timeout=int(os.getenv("JOB_DEADLINE_SECONDS", "1800")))
            except asyncio.TimeoutError:
                process.kill()
                await process.wait()
                code = 124
        status = "success" if code == 0 else "failed"
        await db.jobrun.update(where={"id": run_id}, data={"status": status, "finishedAt": utcnow(), "message": f"exit={code}"})
        with (output / f"runs-{now:%Y-%m-%d}.jsonl").open("a", encoding="utf-8") as log:
            log.write(json.dumps({"runId": run_id, "job": name, "status": status, "startedAt": stamp(now), "finishedAt": stamp(utcnow())})+"\n")
        print(f"runId={run_id} job={name} status={status}")
        if code:
            raise SystemExit(code)
    except Exception as exc:
        await db.jobrun.update(where={"id": run_id}, data={"status": "failed", "finishedAt": utcnow(), "message": type(exc).__name__})
        with (output / f"runs-{now:%Y-%m-%d}.jsonl").open("a", encoding="utf-8") as log:
            log.write(json.dumps({"runId": run_id, "job": name, "status": "failed", "failure": type(exc).__name__})+"\n")
        print(f"runId={run_id} job={name} status=failed reason={type(exc).__name__}")
        raise SystemExit(1) from None
    finally:
        await db.disconnect()


async def status():
    db = Prisma(datasource={"url": os.environ["DATABASE_URL"]})
    await db.connect()
    try:
        for name in COMMANDS:
            last = await db.jobrun.find_first(where={"job": name}, order={"startedAt": "desc"})
            success = await db.jobrun.find_first(where={"job": name, "status": "success"}, order={"finishedAt": "desc"})
            print(json.dumps({"job": name, "lastStatus": last.status if last else "neverRun", "lastSuccess": stamp(success.finishedAt) if success else None}))
    finally:
        await db.disconnect()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("job", choices=[*COMMANDS, "status"])
    args, extra = p.parse_known_args()
    asyncio.run(status() if args.job == "status" else run(args.job, extra))
