# DanceMusic server deployment

For **dancesongs.vain-software.de on your existing shared Nginx server**, start
with [the website and legal deployment guide](website-deployment.md). It covers
hosting the marketing website and public policies, TLS, registration acceptance,
the migration, and the 30-day retention schedules. Nginx serves the policy pages
directly, independently of API/database availability.

This guide adopts the **existing enriched MySQL catalog**. It does not import or
enrich the catalog again. Its standalone alternative runs Caddy, the API and optional MySQL;
systemd is the single scheduling owner. Jobs use the three existing helper modules.
Music_Agent is a separately enabled, bounded metadata worker.

Verification boundary: Python 3.12.10, Prisma Python 0.15.0/CLI 5.17.0 and
disposable MySQL 8.4.13 migrations/API tests were executed on Windows. Linux
Docker, TLS, real SMTP, server timers, production adoption and real-device
ShazamKit require the operator checks below. See [verification.md](verification.md)
for exact local results. Commands below are runnable operator procedures, not
claims that a production server was accessed. Commands assume a POSIX shell.

For every step: working directory and privilege are stated. Replace uppercase
inputs locally. Never paste secrets into tickets or command output. Stop on a
failed check; recovery instructions accompany each step.

## 1. Prepare the host

Working directory: SSH home. Privilege: root for packages/firewall/user setup.
Use an actively supported Ubuntu 24.04 LTS or equivalent Linux, Docker Engine
28+ and Compose plugin 2.35+. Start with 2 CPU, 4 GiB RAM and 30 GiB free disk,
plus at least three catalog dump sizes. No GPU/audio-decoder stack is needed.
Follow Docker's [Ubuntu installation instructions](https://docs.docker.com/engine/install/ubuntu/).

```sh
sudo adduser --disabled-password --gecos '' dancemusic
sudo usermod -aG docker dancemusic
sudo install -d -o dancemusic -g dancemusic -m 750 /srv/dancemusic
sudo apt-get update
sudo apt-get install -y python3.12-venv default-mysql-client age
docker version
docker compose version
sudo ufw allow OpenSSH
sudo ufw allow 80/tcp
sudo ufw allow 443/tcp
sudo ufw enable
```

The deploy user needs Docker privileges; administer that account as a privileged
operator. Set the domain A/AAAA records to this host and verify `getent ahosts
music.example.org`. Do not open 3306, API 8000, Mailpit or monitoring ports publicly.
Check SSH in a second session before closing the first. If DNS/firewall checks
fail, correct them before certificate issuance; keep the database private.

## 2. Obtain and build the releases

Working directory: `/srv/dancemusic`. Privilege: deploy user with Docker access.
The three repositories remain separate; use reviewed immutable commit IDs.

```sh
cd /srv/dancemusic
git clone BACKEND_REPOSITORY_URL DanceMusicPy
git clone AGENT_REPOSITORY_URL Music_Agent
git clone FLUTTER_REPOSITORY_URL dancemusic
git -C DanceMusicPy checkout BACKEND_REVISION
git -C Music_Agent checkout AGENT_REVISION
git -C dancemusic checkout FLUTTER_REVISION
cd DanceMusicPy
# Optional operator venv for schema checks/inventory outside containers (Python 3.12):
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-api.txt
DATABASE_URL=mysql://build:build@localhost:3306/build prisma generate
python -m scripts.schema_sync --agent ../Music_Agent --check
cd ..
cd DanceMusicPy/deploy
cp .env.example .env
chmod 600 .env
mkdir -p secrets backups
chmod 700 secrets backups
```

Set `RELEASE_TAG` to the reviewed release ID in `.env`; `docker compose build api`
builds `dancemusic-api:RELEASE_TAG`. The API requirements are isolated from desktop,
microphone, scraping and LLM packages. Both clients are generated in clean Linux
builds; Windows generated engines are never copied. Check schema alignment using
`python -m scripts.schema_sync --agent ../Music_Agent --check` from DanceMusicPy
in its pinned venv. If the check fails, synchronize and review the model artifact
before building. Preserve the previous image tag for rollback.

## 3. Configure secrets and URLs

Working directory: `DanceMusicPy/deploy`. Privilege: deploy user; secrets mode 600.
Edit `.env` using an editor, filling API/MIGRATION/JOBS_DATABASE_URL, DOMAIN,
PUBLIC_URL, origins, SMTP, APP_LINK and Shazam key identifiers. URL-encode database
passwords. Session tokens are server-issued random values; no shared mobile API
key or token signing secret is used. Keep root/migration credentials separate.

```sh
umask 077
openssl rand -hex 32 > secrets/mysql_root_password
install -m 600 /SECURE_SOURCE/AuthKey_MEDIA_ID.p8 secrets/shazam.p8
sudo chown 10001:10001 secrets/shazam.p8
touch secrets/worker.env
chmod 600 secrets/worker.env
docker compose config --quiet
docker compose build api
```

The Shazam `.p8` must be readable by container UID 10001 (use a dedicated group/ACL
or ownership); it stays server-side. `SHAZAM_KEY_FILE` points to `/run/secrets/shazam.p8`.
For an existing external DB, set all three URLs to its private reachable hostname;
omit the localdb profile. Define MUSIC_AGENT_DIR/ENRICHMENT_OUTPUT_DIR even if
maintenance is disabled so Compose interpolation is complete. `worker.env` contains
only the metadata DB identity, a stable `DATABASE_INSTANCE_ID` for any manual
checkpointed full runs, and any explicitly enabled worker provider keys.
Never give it API/session credentials or private history privileges. If config
validation fails, repair placeholders; do not run `docker compose config` without
`--quiet` where it might print interpolated secrets.

## 4. Inventory and back up the enriched database

Working directory: source DB operator's secure directory. Privilege: read/dump
account. Create a mode-600 MySQL option file `source.cnf` containing `[client]`,
host, user and password. Set DATABASE_URL only in a protected shell environment
for read-only inventory; do not print it. Run the inventory with the old or newly
generated client; it uses raw read-only SQL, not new model columns.

```sh
umask 077
mysqldump --defaults-extra-file=source.cnf --single-transaction --quick \
  --routines --triggers --events --hex-blob --no-tablespaces dancemusic \
  | gzip > catalog-before.sql.gz
gzip -t catalog-before.sql.gz
sha256sum catalog-before.sql.gz > catalog-before.sql.gz.sha256
# From a pinned DanceMusicPy Python environment with source DATABASE_URL set:
python -m scripts.inventory --out inventory-before.json
```

Inventory records schema/version, IDs/counts, metadata/relation hashes, duplicate
dance links and feedback scales without exporting credentials/private history.
Securely transfer dump, checksum and inventory using SSH/SFTP. Preserve
Music_Agent/outputs and checkpoints separately (encrypted archive/off-server copy).
If the DB is already on the target, back it up there; do not replace it. A failed
dump/checksum blocks migration: repeat the backup and prove a restore first.

## 5. Prepare private storage and identities

Working directory: `DanceMusicPy/deploy`. Privilege: deploy user and DB admin.
For a new target MySQL instance only:

```sh
docker compose --profile localdb up -d mysql
docker compose --profile localdb ps mysql
docker volume ls --filter label=com.docker.compose.project=dancemusic
```

There is no host MySQL port. MySQL files live in `dancemusic_mysql_data`; job
results in `dancemusic_job_outputs`; Caddy certificates in `dancemusic_caddy_data`.
External DB users need equivalent private connectivity and encrypted transport
where required by that DB. Restore/adopt tables in step 6 before applying the
table-level grants in `roles.sql.example`.

Before migration, fill a private `bootstrap.sql.example` copy with the migrator
password from MIGRATION_DATABASE_URL, and apply it as DB administrator. The
bootstrap grant works before application tables exist:

```sh
cp bootstrap.sql.example secrets/bootstrap.sql
chmod 600 secrets/bootstrap.sql
# Edit the password locally. For an external DB use its protected admin option file:
mysql --defaults-extra-file=/SECURE_PATH/target.cnf dancemusic < secrets/bootstrap.sql
# For Compose MySQL instead, first install a protected admin option file:
install -m 600 /SECURE_PATH/target.cnf secrets/target.cnf
docker compose -f compose.yaml -f compose.restore.yaml --profile localdb up -d mysql
docker compose exec -T mysql mysql --defaults-extra-file=/run/secrets/target.cnf dancemusic < secrets/bootstrap.sql
```

Choose the external or Compose command, not both against an unknown instance.
After step 6 migrations, fill a **private copy** of `roles.sql.example` with distinct
random hex passwords and apply it using the same admin option file. That file defines API
private writes, generator signal reads/publication writes, metadata column writes
and migration privileges. Restrict `%` hosts to the deployment network where your
MySQL environment supports stable source hosts. Verify `SHOW GRANTS FOR
'dm_enrich'@'%';`: no accounts, sessions, events or feedback access. If grants
fail, repair the specific grant; do not grant all privileges to every service.

## 6. Restore, baseline, rehearse and migrate

Working directory: `DanceMusicPy/deploy`. Privilege: DB admin/migrator. First use
a **restored staging database**, never the only production copy. For a fresh
target instance, restore the source dump using the official client container;
place `target.cnf` under secrets with private socket/TCP connection settings.

```sh
sha256sum -c catalog-before.sql.gz.sha256
gzip -dc catalog-before.sql.gz | docker compose exec -T mysql \
  mysql --defaults-extra-file=/run/secrets/target.cnf dancemusic
```

Mount `target.cnf` read-only into the mysql service for that command (an operator
override file or protected client container is appropriate). For an already-hosted
DB, skip restore and use its backed-up copy for rehearsal.

Inspect `information_schema`, especially album/release precision and existing
indexes. The supplied migration expects the checked-in pre-integration schema.
If live album or equivalent columns already exist, map their data and prepare a
reviewed compatible forward migration/baseline on the restored copy. Do not blindly
apply duplicate-column changes. Resolve duplicate DanceSong/recommendation links
from evidence before creating uniqueness constraints; preserve an audit of changes.

If `_prisma_migrations` already tracks the two 202602 migrations, retain it. For an
untracked existing database that matches both baseline migrations, record those
as already applied **only after schema comparison**:

```sh
docker compose --profile ops run --rm migrate prisma migrate resolve --applied 20260220153301_various_changes
docker compose --profile ops run --rm migrate prisma migrate resolve --applied 20260220155419_youtube_url
docker compose --profile ops run --rm migrate
docker compose --profile ops run --rm migrate python -m scripts.inventory \
  --out /tmp/inventory-after.json
docker compose --profile ops run --rm migrate python -m scripts.prepare_catalog
docker compose --profile ops run --rm migrate python -m scripts.prepare_catalog --apply
```

Use a bind mount for before/after inventory files when comparing across containers:
`run --rm -v "$PWD/backups:/inventory" migrate python -m scripts.inventory --out
/inventory/after.json --compare /inventory/before.json`. Compare **before** key
backfill, since only additive columns should change; preparation changes keys only.
The feedback audit preserves consistent legacy residual totals. Impossible scales
or inconsistent counts stop adoption. Reconcile from original feedback evidence
in an explicit reviewed data migration and retain the inventory; never reinterpret
a sum as a star rating. Existing guest votes remain, legacy usernames cannot be claimed.
For votes not represented by per-user feedback rows, the audit requires independent
scale evidence. Only after verifying that those legacy aggregates are like/dislike
sums may the operator add `--legacy-score-sums-verified` to preparation; the flag
does not convert or discard any votes.

Only empty development/test databases may simply run all migrations from zero.
Never use reset, unconditional db push or wholesale reseeding on this catalog.
Migrations run once per release via the one-shot service. A failed MySQL DDL change
may be partially applied: inspect restored rehearsal, use Prisma resolve only after
review, and forward-repair; do not rerun destructive setup. No enrichment is required.

## 7. Start and check the API

Working directory: `DanceMusicPy/deploy`. Privilege: deploy user.

```sh
docker compose up -d api
docker compose ps api
docker compose logs --tail=100 api
docker compose exec -T api python -c \
 "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8000/health/ready').read().decode())"
```

Expected ready response: `{"status":"ready"}`. Liveness is `/health/live`.
Readiness verifies required catalog/account/profile columns. A 503 means check
DB reachability, grants, migrations and lookup preparation, not start enrichment.
Request logs contain IDs/status/timings; Uvicorn access logs are disabled to avoid
query/token leakage. If readiness fails, keep the old release serving until repaired.

## 8. Enable and verify HTTPS

Working directory: `DanceMusicPy/deploy`. Privilege: deploy user; DNS/firewall admin.

```sh
docker compose up -d proxy
docker compose logs --tail=100 proxy
curl --fail https://music.example.org/health/live
curl --fail https://music.example.org/health/ready
docker compose exec -T proxy caddy validate --config /etc/caddy/Caddyfile
```

Caddy issues/renews certificates in its persistent volume and routes only intended
v1/health paths. The API trusts forwarded headers only from the configured private
subnet; adjust both network and command if it conflicts with your host. Caddy bounds
bodies/timeouts; the API enforces IP auth/content rate limits with Retry-After.
Scale the limiter into a shared edge store before adding workers. Set explicit web
origins; wildcard credentialed CORS is not used. Do not publish DB/jobs or worker keys.
For certificate failures, fix DNS/80/443 reachability and inspect Caddy logs; keep its
volume, avoid repeated certificate-volume deletion and CA rate-limit loops.

## 9. Configure mail, account links and ShazamKit

Working directory: deploy directory and mobile checkout. Privilege: mail/Apple
developer operator. For local/staging mail **only**, start the Mailpit override:

```sh
docker compose -f compose.yaml -f compose.dev.yaml up -d mailpit api
# SSH tunnel if remote; Mailpit UI is bound to loopback only:
ssh -L 8025:127.0.0.1:8025 DEPLOY_USER@SERVER
```

Open `http://localhost:8025`. Use synthetic `example.test` users. Set production
SMTP_HOST/PORT, SMTP_TLS=true, SMTP credentials and MAIL_FROM/domain records, then
remove Mailpit settings/override. Registration/login/verification/reset tests below
must succeed before release. Links use `dancemusic://account?action=verify|reset&token=...`.
Android manifest/iOS URL types and app_links handle cold/warm starts; the screen also
accepts pasted tokens. For a store release, register verified HTTPS App/Universal
Links to avoid custom-scheme interception and configure APP_LINK/mobile association
files together. Tokens are hashed, expiring and single-use.

Enable ShazamKit under App Services on the iOS App ID using
[Apple's setup instructions](https://developer.apple.com/help/account/services/shazamkit/).
No custom ShazamKit entitlement is added to the code signature. Android requires an Apple
Media ID/private signing key: [Apple ShazamKit](https://developer.apple.com/shazamkit/)
and [Android setup](https://developer.apple.com/shazamkit/android/). The server
`GET /api/v1/recognition/token` signs a one-hour ES256 developer token; Flutter
fetches it when starting Android recognition, so renewal needs no app rebuild.
Keep `.p8` out of source/mobile. Rotate key ID/file and restart API when rotating.
If the token endpoint returns recognition_unconfigured, configure the real provider
identity; do not substitute backend audio analysis. Local provider callbacks are
mocked; real account/provider configuration remains an operator check.

## 10. Register actual recurring jobs

Working directory: `DanceMusicPy/deploy`. Privilege: deploy user for commands;
root to install systemd files. No other cron/container scheduler should own these.

```sh
docker compose --profile ops run --rm jobs python -m helpers.generate_monthly_charts --dry-run
docker compose --profile ops run --rm jobs python -m helpers.generate_weekly_recommendations --dry-run
docker compose --profile ops run --rm jobs python -m helpers.generate_user_weekly_recommendations --all-users --dry-run
# Initial publications, in dependency order:
docker compose --profile ops run --rm jobs python -m helpers.run_job monthly
docker compose --profile ops run --rm jobs python -m helpers.run_job global
docker compose --profile ops run --rm jobs python -m helpers.run_job personal
sudo sh ./install-timers.sh "$PWD" dancemusic
systemctl list-timers 'dancemusic-*'
systemctl status dancemusic@global.service
journalctl -u dancemusic@global.service --since today
docker compose --profile ops run --rm jobs python -m helpers.run_job status
```

Sources are `helpers/generate_monthly_charts.py`, `generate_weekly_recommendations.py`
and `generate_user_weekly_recommendations.py`. systemd runs the observable
`helpers.run_job` wrapper: monthly first-of-month 02:15 (previous month), global
Monday 02:30 (current ISO week), personal Monday 03:00 after global success, dirty
profiles every 15 minutes capped at 200. All calendar decisions use Europe/Berlin.
Persistent timers catch missed activations after downtime. Failed commands retry
after five minutes, capped at three starts per two hours for each unit. Inspect last success
and explicitly backfill missed older periods; systemd persistence does not invent
every missed week. Locks/transactions protect each period/scope; failures retain
old publications. Job deadlines are 30 minutes; CPU/RAM are capped. Empty pools fail.

For explicit retries/backfills, use `--month YYYY-MM` or `--date YYYY-MM-DD` with
the corresponding source module and `--force` only after reviewing that historical
replacement. Their sourceCutoff is the current generation snapshot, not fabricated
historical feedback. Raw module dry-runs do not write publications.

`job_runs` and persistent `/outputs/jobs/runs.jsonl`/per-run logs record execution.
Monitor a non-success/latest stale run, missing current ISO pool, missing prior
month chart and profiles staying dirty beyond two refresh intervals. Inspect
`helpers.run_job status` on restart. For failure, read its run log, correct the
dependency and rerun the same period; don't clear publication tables manually.

Music_Agent audit found no separate weekly/monthly generator definitions. Its
completed root outputs stay preserved. Optional maintenance is an explicit
one-shot container with the correct executable and root output mount:

```sh
docker compose --profile maintenance build maintenance
docker compose --profile maintenance run --rm maintenance python src/run_incremental_maintenance.py \
  --limit 50 --dry-run --output-dir /outputs/maintenance
```

Only after enabling bounded maintenance and reviewing its credentials/budget may
an operator install a weekly/monthly systemd timer invoking the same one-shot
command without --dry-run. Use the supplied `maintenance.service.example` and
`maintenance.timer.example`, recording that job's owner alongside the core timers.
After editing their checkout path/user and configuring worker.env:

```sh
sudo install -m 644 maintenance.service.example /etc/systemd/system/dancemusic-maintenance.service
sudo install -m 644 maintenance.timer.example /etc/systemd/system/dancemusic-maintenance.timer
sudo systemctl daemon-reload
sudo systemctl enable --now dancemusic-maintenance.timer
systemctl list-timers dancemusic-maintenance.timer
journalctl -u dancemusic-maintenance.service --since today
```

Each run writes a unique JSONL; the full completed pipeline is never restarted by
the API or core schedules. Existing full-run checkpoints are database/run scoped;
unscoped old checkpoints must be archived and given new paths, not silently reused.
Set a stable, non-secret DATABASE_INSTANCE_ID in worker.env for checkpointed runs;
use a different logical ID for a restored test catalog. Credentials are excluded
from checkpoint fingerprints, so password rotation does not change catalog identity.

## 11. Configure and build Flutter

Working directory: mobile repository. Privilege: developer. Use Flutter 3.47.0 /
Dart 3.13.4 (or a tested compatible release), JDK 21/17+, Android SDK and Xcode/macOS
for iOS. Gradle/AGP/Kotlin versions are pinned in the Android build files. iOS target
is 15+. Microphone permission declarations are included; enable the ShazamKit
App ID service in the Apple developer account.

```sh
flutter pub get
flutter analyze
flutter test
# Android emulator to a loopback-published development API:
flutter run --dart-define=API_BASE_URL=http://10.0.2.2:8000
# Real device: use staging HTTPS or a LAN development host with explicit debug config.
flutter run --dart-define=API_BASE_URL=https://staging.example.org
flutter build appbundle --release --dart-define=API_BASE_URL=https://music.example.org
# macOS with the Apple team/provisioning profile configured:
cd ios && pod install && cd ..
flutter build ipa --release --dart-define=API_BASE_URL=https://music.example.org
```

Release builds reject a non-HTTPS API_BASE_URL. Configure a real Android release
keystore using `key.properties`/environment; debug signing is not a store release.
Copy `android/key.properties.example` to the ignored `android/key.properties`, set
its real keystore path/alias and provide ANDROID_KEYSTORE_PASSWORD and
ANDROID_KEY_PASSWORD through the protected build environment. Release tasks fail
with a configuration error if the signing file is absent.
The vendored ShazamKit adapter retains the upstream SDK/license, fixes lifecycle
cleanup and documents local changes in `third_party/flutter_shazam_kit/INTEGRATION.md`.
Verify its Apple Android SDK license/version for distribution. Other desktop/web
platforms support browsing and show recognition unavailable. If build/device checks
fail, fix those platform settings before distributing; mock tests do not prove a
working microphone/provider configuration.

## 12. Verify the features end to end

Working directory: operator shell/device. Privilege: guest or synthetic test account.
Set SONG_ID, ARTIST and TITLE from the preserved database, never a guessed seed.

```sh
curl --fail https://music.example.org/api/v1/songs/SONG_ID
curl --fail -H 'Content-Type: application/json' \
  --data '{"artist":"KNOWN ARTIST","title":"KNOWN TITLE","providerIds":{}}' \
  https://music.example.org/api/v1/songs/lookup
curl --fail 'https://music.example.org/api/v1/charts'
curl --fail 'https://music.example.org/api/v1/songs/random?limit=10'
curl --fail 'https://music.example.org/api/v1/selections/seasonal?date=2026-12-31'
```

Lookup returns match plus song.id/artist/album/dances/tags/links/image/release;
missing values are null, empty arrays stay empty. Unknown identity is 404; distinct
recordings are not merged; ambiguous matches request selection. Verify guest use
creates no User/event rows and reports guestRandom suggestions.

With Mailpit synthetic accounts, run register → verify link → login → refresh →
logout, then recovery → reset → login. Store token responses privately (mode-600
files/secure mobile storage) and redact them from evidence. Check a second device
sees the same selected dances/genres. Enable history, open one card and recognize
one catalog song: history should have one event for each gesture/recognition.
Retry the same UUID and confirm one row. No raw audio/multipart request should
reach the backend; inspect network request shapes, not token contents.

Like/dislike/reverse/remove votes from two synthetic accounts and confirm sum/count.
Disliked songs disappear immediately. Run dirty refresh after global success and
confirm personal source/freshness changes without requiring likes. Turn history
off (no new rows), retain explicit preferences, turn personalization off (random),
clear history (zero contributions), switch accounts (no private cache carryover),
delete a test account (sessions/events/current votes removed, catalog and old chart
snapshots retained). Verify all applicable seasonal tags including 12–1 and empty
periods. Save only redacted responses and run IDs. A failed scenario blocks release.

## 13. Operate, back up and restore

Working directory: deploy/secure backup destination. Privilege: backup operator.
Monitor HTTPS readiness, container health, latest job success and stale periods.
The shared-Nginx profile uses project-specific API/job/Nginx/scheduler log retention;
see website-deployment.md. Retain encrypted backups for **at most 30 days**, including
pre-release snapshots and off-server copies. The independent file-retention timer
expires encrypted `*.sql.gz.age` files in `deploy/backups`; configure the same
expiry at any external backup destination. Keep required backups within that window
using the protected backup account.

```sh
docker compose ps
docker compose --profile ops run --rm jobs python -m helpers.run_job status
systemctl list-timers 'dancemusic-*'
# Using a mode-600 backup.cnf and an operator-configured age recipient:
umask 077
mysqldump --defaults-extra-file=backup.cnf --single-transaction --quick \
  --no-tablespaces --routines --triggers --events dancemusic \
  | gzip | age -r BACKUP_AGE_RECIPIENT > catalog-UTC_TIMESTAMP.sql.gz.age
sha256sum catalog-UTC_TIMESTAMP.sql.gz.age > catalog-UTC_TIMESTAMP.sql.gz.age.sha256
```

Transfer to the configured off-server destination and verify its checksum. Monthly,
decrypt to an isolated restore DB, run inventory comparison and smoke tests with
outbound mail/provider calls disabled. Record restore time and result. Back up Caddy
state and enrichment outputs separately. No backend recording storage exists.
Rotate DB/SMTP/Apple keys by updating protected files/URLs, restarting only affected
services and checking readiness/recovery/token issuance. For loss of a token device,
revoke its session; password reset revokes all devices. A stopped metadata worker
must not interrupt content/auth. Re-enable it only for approved bounded maintenance.

## 14. Update and roll back while preserving data

Working directory: release/deploy checkout. Privilege: release operator.

```sh
# First: complete step 4 backup and a restored-copy migration rehearsal.
docker compose --profile ops run --rm jobs python -m helpers.run_job status
sudo systemctl stop dancemusic-monthly.timer dancemusic-global.timer dancemusic-personal.timer dancemusic-dirty.timer
# Check out reviewed new revisions; set a new RELEASE_TAG in the private .env.
docker compose build api
docker compose --profile ops run --rm migrate
docker compose up -d api proxy
curl --fail https://music.example.org/health/ready
# Repeat step 12 smoke scenarios, then:
sudo systemctl start dancemusic-monthly.timer dancemusic-global.timer dancemusic-personal.timer dancemusic-dirty.timer
```

For a compatible additive release failure, set RELEASE_TAG to the retained previous
image and run `docker compose up -d --no-build api proxy`, then readiness/smoke checks.
Do not roll back to the old username/shared-key backend publicly. Database schema
rollback is separate: MySQL DDL may be irreversible and should receive a reviewed
forward fix. A disaster restore goes to a separate verified instance, followed by
an explicit traffic switch and recovery of any newer data. Never reset production,
delete the MySQL volume or run full enrichment as a recovery action.
# Current shared-Nginx deployment

For dancesongs.vain-software.de, use [website-deployment.md](website-deployment.md)
for the new virtual host, public policies, registration acceptance and 30-day
retention. The database adoption/backup precautions below still apply; the
standalone Caddy instructions are an alternative deployment, not instructions to
replace the existing Nginx server or its other sites.

