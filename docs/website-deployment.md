# dancesongs.vain-software.de: website, registration and 30-day retention

This is the deployment path for the existing **shared Nginx server**. It adds one
virtual host and a loopback API port; do not replace `nginx.conf`, remove other
sites, or run the bundled Caddy proxy on ports 80/443.

The changes are prepared locally. DNS, the live server, TLS certificates and
production data have not been accessed or changed.
Executed checks and their limits are recorded in
[legal-website-verification.md](legal-website-verification.md).

## Public pages

After deployment:

- Website: https://dancesongs.vain-software.de/
- Privacy policy: https://dancesongs.vain-software.de/privacy/
- Terms: https://dancesongs.vain-software.de/terms/
- Imprint: https://dancesongs.vain-software.de/imprint/
- Account-deletion instructions/request contact:
  https://dancesongs.vain-software.de/account-deletion/

The landing page uses local assets, system fonts and no JavaScript, trackers or
cookies. Download entries say “Bald verfügbar”; add genuine store URLs in
`website/site.json` when available. Do not substitute unrelated store links.

## Build and preview

From the backend root, with its Python API dependencies installed:

```sh
python -m scripts.build_website
python -m scripts.build_website --check
python -m http.server 8033 --bind 127.0.0.1 --directory website/dist
```

`website/dist` is generated and ignored by Git. Nginx serves it directly, including
the full policy text, without needing the API/database to be running. The Docker
image also builds/includes it and can serve the same pages for local development.

## Registration and legal revisions

### Account deletion

Signed-in users can open **Account & preferences → Delete account** in the app
and confirm the deletion. This calls authenticated `DELETE /api/v1/me`, which
removes the account, legal-acceptance record, sessions, tokens, preferences,
history and current votes, and adjusts the live vote totals. Previously published
aggregate charts without a person reference can remain. Copies in backups expire
within the configured 30-day backup period.

The public `/account-deletion/` page explains the in-app action and provides the
support email for manual requests when app access is unavailable. Verify the
requester's ownership before processing a manual request; never ask for their
password. The public website does not provide an authenticated deletion form.

### Registration

New registrations require `termsAccepted: true`, `termsVersion` and
`privacyNoticeVersion`. Missing fields fail validation; false acceptance returns
400; an outdated revision returns 409 before account creation or email delivery.
Login/password recovery do not require these registration-only fields.

The app presents an unchecked terms agreement and separate buttons opening the
terms and privacy notice before registration. Viewing a document never checks the
agreement. Privacy is presented as information, without a compulsory blanket
privacy-consent checkbox. Optional history still starts disabled.

The server records the current document revision and a server-generated UTC
acceptance timestamp on the new Account row. It does not collect an additional
IP address or user-agent for this evidence. Repeating registration cannot overwrite
an existing acceptance record or password. The additive migration leaves existing
accounts' acceptance fields NULL; this is not evidence that legacy users accepted
new terms. Requiring existing users to accept changed terms is a separate future
rollout decision, not silently inferred from login.

Apply `migrations/202611120001_legal_acceptance/migration.sql` using the existing
non-destructive Prisma migration process. Readiness checks detect missing columns.
Never reset/push the populated catalog. Rehearse migrations against a restored
copy as described in [server-deployment.md](server-deployment.md).

The app source is `dancemusic/lib/Content/legal_documents.dart`. Its export is
checked in at `website/legal/2026-11-12.1.json`; website pages are generated from
this exact text. Before releasing another revision:

1. Choose a new revision in the Flutter `LegalDetails.termsVersion` and backend
   `service/legal.py` (also update the date and relevant texts).
2. From the Flutter root, run
   `dart tool/export_legal_documents.dart BACKEND_ROOT/website/legal/NEW_VERSION.json`.
   Use `--check` to verify an existing export without changing it.
3. Keep previous JSON revisions unchanged. Rebuild the website: every revision
   has permanent public pages under `/legal/VERSION/terms/`, `/privacy/`, `/imprint/`.
4. Release compatible app/backend versions together. Outdated app bundles are
   explicitly told to update before registering; their old document version is
   never silently relabelled as current.

The flow supports the notice, access and agreement requirements in
[§ 305 BGB](https://www.gesetze-im-internet.de/bgb/__305.html); this does not certify
the substantive legal validity of every term. Review the final texts, legal bases
and third-party arrangements for the actual operator before launch.

## Nginx and API deployment

The examples use `/srv/dancesongs/DanceMusicPy` for the backend checkout. Adjust
that root in the new vhost if your server uses another location. Keep secrets out
of the static `website/dist` folder.

1. Set DNS for `dancesongs.vain-software.de` to the intended server and build the
   static website there. Ensure Nginx can traverse/read `website/dist`.
2. Set `deploy/.env` using `.env.example`. Use the real database/SMTP/Apple values;
   keep `PUBLIC_URL=https://dancesongs.vain-software.de`,
   `HISTORY_RETENTION_DAYS=30`, and
   `COMPOSE_FILE=compose.yaml:compose.nginx.yaml`. The API is published only on
   `127.0.0.1:8032`. If that port is occupied, change `API_LOOPBACK_PORT` and the
   Nginx `proxy_pass` together.
3. Install host Python 3.12+ and logrotate. The file-retention command uses only
   the Python standard library. Prepare the app-owned log directory before
   starting containers:

   ```sh
   cd /srv/dancesongs/DanceMusicPy/deploy
   sudo install -d -o 10001 -g 10001 -m 750 logs/api
   docker compose build api
   docker compose --profile ops run --rm migrate
   docker compose up -d api
   ```

   Use `--profile localdb` only if this deployment deliberately owns a new local
   database. Preserve the existing populated catalog and its deployment settings.

4. Install a certificate for this hostname using your existing certificate
   management process. For a new webroot certificate, an HTTP bootstrap vhost is
   supplied at `deploy/nginx/dancesongs.vain-software.de.http.conf`; it serves only
   this project's pages and ACME directory. Obtain the certificate before enabling
   the TLS vhost, which references `/etc/letsencrypt/live/dancesongs.vain-software.de/`.
   Enable renewal through the server's existing certificate tooling.
5. Install `deploy/nginx/dancesongs.vain-software.de.conf` as a **new** site, after
   adjusting the filesystem root if needed:

   ```sh
   sudo install -d -m 755 /var/log/dancesongs.vain-software.de
   sudo install -m 644 nginx/dancesongs.vain-software.de.conf /etc/nginx/sites-available/dancesongs.vain-software.de.conf
   sudo ln -s /etc/nginx/sites-available/dancesongs.vain-software.de.conf /etc/nginx/sites-enabled/dancesongs.vain-software.de.conf
   sudo nginx -t
   sudo systemctl reload nginx
   ```

   Create the symlink only if it does not exist. Test configuration successfully
   before reloading. Confirm the other two websites still respond normally.
6. Install/update this project's timers and log rotation with the actual
   deployment user (example: `dancemusic`):

   ```sh
   sudo sh ./install-timers.sh "$PWD" dancemusic
   docker compose --profile ops run --rm jobs python -m helpers.run_job retention
   docker compose --profile ops run --rm jobs python -m helpers.run_job status
   systemctl list-timers 'dancemusic-*'
   sudo logrotate --debug /etc/logrotate.d/dancemusic
   ```

   Reapply the updated grants in `deploy/roles.sql.example` to the existing job
   role as appropriate; do not rerun its CREATE USER statements blindly. Retention
   needs delete access to legacy history/job-run metadata and permission to
   invalidate affected users' recommendations. It does not need password hashes.

The Nginx override disables persistent Docker logs for the API, because it writes
its own rotated file logs. Own one-shot job containers are removed by `--rm` and
keep their output in the retained job directory. Do not enable duplicate unmanaged
API access logs. Nginx access logging is off for this vhost; its error log has its
own project-scoped rotation. The override trusts forwarded headers only behind
the loopback-bound API and the project's trusted Docker networks; Nginx overwrites
the forwarded client address. Keep port 8032 private.

## What the retention implementation covers

- **History:** default 30 days; settings above 30 fail fast. An hourly `retention`
  job runs independently of recommendations. It drains expired records in small
  committed batches, clears derived personal publications and marks profiles
  dirty. It also removes expired legacy history and job-run metadata.
- **Reads/ranking:** expired history is excluded immediately, even before the
  next deletion sweep. The implicit ranking window cannot exceed retained history.
- **Account data:** accounts, preferences, current votes and acceptance evidence
  remain until account deletion; they are not subject to the history sweep.
- **Job logs:** per-run logs and daily manifests expire after 30 days. The old
  append-only manifest is filtered by record timestamp during migration.
- **API logs:** daily UTC file rotation retains 29 archives plus the current
  file; the retention job also expires old rotated files after 30 days.
- **Nginx/scheduler logs:** the installed logrotate policy targets only this
  project's paths, retaining at most 30 daily files. It does not change the
  shared host's global journal or other websites' log policies.
- **Backups:** the separate hourly host command deletes expired `*.sql.gz.age`
  files in `deploy/backups`, even if MySQL or recommendation jobs are unavailable.
  Backups named `dancemusic-YYYYmmddTHHMMSSZ.sql.gz.age` also use their original
  timestamp so copying them cannot reset their retention clock. Keep backup files
  in that managed directory, owned by the deployment/backup user. If copies are
  sent to other storage, configure the same 30-day expiry at that destination.

File cleanup resolves the explicitly configured data directory, skips symlinked
files and subdirectories (including junctions), and never recursively removes
directories. It rejects filesystem roots and the home directory. Cleanup failures must be
monitored; an offline machine cannot execute a timer. Persistent timers catch up
on restart. After any restore, rerun retention and reapply user deletions before
making restored data available.

## Launch checks

Build the mobile release with `API_BASE_URL=https://dancesongs.vain-software.de`
(for example, `flutter build appbundle --dart-define=API_BASE_URL=https://dancesongs.vain-software.de`).
Keep the versioned app/legal export and backend release compatible.

Verify the five public URLs above over HTTPS without login and with the API
temporarily stopped; the website/policies should still load from Nginx. Register
a test account: the unchecked agreement must block submission; the terms/privacy
links must open; successful registration must record its current revision and
server timestamp. Missing, false or stale acceptance must also fail at the API.
Verify a 31-day-old test history row is removed while a 29-day-old row, preferences
and votes remain. Verify expiry in the managed backup/log directories.

Publish the privacy URL and account-deletion URL in the store listings, and align
store data-safety disclosures with the production SMTP/image/ShazamKit setup.
