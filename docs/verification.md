# Integration verification — 2026-11-11

Implemented in the three separate working repositories; no commits or production
deployment were performed. Existing unrelated edits, enrichment results/checkpoints
and the specification were preserved. Production access was not supplied.

## Executed checks

| Check | Result |
| --- | --- |
| Python | 3.12.10, repository venv |
| Prisma | Python 0.15.0 / CLI 5.17.0; schema validation and client generation passed |
| Fresh MySQL 8.4.13 fixture | All four migrations applied to a new database on loopback port 33407 |
| Backend regression suite | **20 passed in 64.81s**, including legacy adoption, strict normalized lookup, ambiguity/nulls, sessions/reset/concurrent refresh replay, concurrent votes and uncertain-commit retries, both implicit signals, account deletion, monthly/weekly publications, overlapping locks, cold-start refresh, rate/input bounds, seasonal date pagination, SMTP certificate verification and actual least-privilege grants |
| Music_Agent isolated tests | **5 passed**; evidence/review gates, nonblank patches, release precision, credential-free checkpoint identity, bounded checkpoint resumption and preview/apply separation; providers mocked |
| Flutter | 3.47.0 / Dart 3.13.4 |
| Flutter analysis | No issues found |
| Flutter unit/widget suite | **8 passed**; recognition states, JSON-only lookup, deduplicated events, consent/guest transitions, secure refresh concurrency and catalog metadata display |
| Android debug build | Passed, JDK 21, Gradle 8.14.3, AGP 8.11.1, Kotlin 2.2.20 |
| Web discovery build | Passed; recognition intentionally unavailable on unsupported platforms |
| Compose 2.35.1 | Production, development override and disposable-test configurations validated with `config --quiet` and placeholder environment |
| Caddy 2.10.2 | Adaptation/validation passed; inspected matched API handler precedes the 404 fallback |
| Scheduler assets | `bash -n deploy/install-timers.sh` passed; Linux systemd registration remains an operator step |
| Actual generation commands | All three module dry-runs passed on the disposable catalog |
| Observable job wrappers | monthly/global/personal/dirty all completed successfully; `helpers.run_job status` reported success and UTC last-success values for all four |
| Python syntax/schema synchronization | Compilation and canonical/agent model drift check passed |

The final backend regression command was:

```powershell
$env:TEST_DATABASE_URL='mysql://root@127.0.0.1:33407/dancemusic_final_integration_test'
.venv/Scripts/python.exe -m pytest -q --durations=3
```

This URL identifies an explicitly created disposable fixture, never the existing
catalog. The preservation test creates another uniquely named disposable database,
loads the pre-integration schema and representative enriched records, applies the
forward migration and compares retained IDs, counts and original-data hashes.
It verifies nullable album and legacy recommendation ownership without catalog reseeding.
The feedback test exercises 96 concurrent same-vote writes before reversal,
removal and account deletion. A separate simulated lost commit response proves
bounded retries preserve one vote. Concurrent refresh requests cannot rotate the
same token twice; replay revokes the device. The temporary MySQL server was shut
down after verification.

Other executed commands (working directory as indicated):

```text
DanceMusicPy:
  python -m prisma validate --schema schema.prisma
  python -m prisma generate --schema schema.prisma
  python -m prisma migrate deploy --schema schema.prisma
  python -m scripts.schema_sync --agent ../Music_Agent --check
  python -m scripts.export_contract --flutter FLUTTER_CHECKOUT
  python -m unittest discover -s ../Music_Agent/multi-agents-system/tests -v
  python -m helpers.generate_monthly_charts --dry-run
  python -m helpers.generate_weekly_recommendations --dry-run
  python -m helpers.generate_user_weekly_recommendations --all-users --dry-run
  python -m helpers.run_job monthly
  python -m helpers.run_job global
  python -m helpers.run_job personal
  python -m helpers.run_job dirty
  python -m helpers.run_job status

Flutter checkout:
  flutter pub get
  flutter analyze --no-pub
  flutter test --no-pub
  flutter build apk --debug --no-pub --dart-define=API_BASE_URL=https://example.test
  flutter build web --no-pub --dart-define=API_BASE_URL=https://example.test

DanceMusicPy/deploy:
  docker-compose --env-file .env.example -f compose.yaml config --quiet
  caddy adapt --config Caddyfile --validate
```

On this Windows host, the working Flutter invocation uses the installed Dart
executable and Flutter tool snapshot directly:

```powershell
& 'C:/flutter/bin/cache/dart-sdk/bin/dart.exe' `
  --packages=C:/flutter/packages/flutter_tools/.dart_tool/package_config.json `
  C:/flutter/bin/cache/flutter_tools.snapshot test --no-pub
```

The normal batch launcher and temporary test outputs were blocked by restricted
process/cache access; validation used approved SDK/cache and temporary-directory
access. Initial failing tests found millisecond event
deduplication and platform-dependency issues; these were corrected before the final
passing runs. Database-role tests caught and corrected the job-lock permission and
an unnecessary account-row write lock. Caddy adaptation caught and corrected its
fallback routing order. An unrelated helper's original UTF-8 content and existing
user edit were restored after a cleanup encoding issue.

## Remaining operator checks

- The existing enriched database could not be inventoried: its configured local
  server at `localhost:3306` was unreachable. No migration, reset, import or
  enrichment was run against it. Perform the guide's backup, live-schema audit,
  restored-copy rehearsal and explicit legacy-scale reconciliation before adoption.
- Docker daemon/image execution and clean Linux staging deployment were unavailable.
  Dockerfiles and CI checks are supplied; Compose/Caddy configuration checks are
  distinct from an executed Linux stack.
- No real microphone/provider recognition was performed. Supply Apple Media ID/key
  configuration for Android and enable the iOS App ID's ShazamKit service, then
  verify a real sample → HTTPS JSON lookup → catalog result. No backend recording
  upload route/storage exists.
- iOS build/signing requires macOS/Xcode and the Apple developer account. Release
  Android signing, real-device permissions/background cleanup and platform account
  links need operator/device validation. Debug and web builds do not prove these.
- SMTP delivery was mocked in automated tests; Mailpit instructions are provided.
  Production email, domain/TLS issuance/renewal, App/Universal Link associations,
  registered systemd timers, backup transfer/restore and restart/rollback checks
  require the actual server and credentials.
- Compiler warnings flag future Flutter support changes for the pinned Android
  toolchain. Web builds succeed for JavaScript; some dependencies are not Wasm
  compatible, and the pre-existing web bootstrap emits deprecation warnings.
- Previously embedded database/mail/provider credentials were removed from active
  source. Rotate any still-valid historical credentials before production; Git
  history was not rewritten.

Follow [server-deployment.md](server-deployment.md) for the numbered operator
procedure and [contract.md](contract.md) for identity, privacy, scoring and period semantics.
