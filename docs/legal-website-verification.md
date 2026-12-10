# Legal and website verification — 12 November 2026

Implemented locally in the existing working checkouts. No production server,
existing catalog, DNS, certificates or other hosted websites were changed.

| Check | Result |
| --- | --- |
| Backend regression suite | **27 passed in 374.68s**, against a separate MySQL 8.4.13 instance on loopback port 33408 |
| Schema/migrations | Prisma validation and client generation passed; all five migrations applied to the fresh disposable database |
| Shared schema | Backend/Music_Agent model definitions match; nullable acceptance columns preserve existing accounts |
| Registration | Missing/false/non-boolean/stale agreement rejected before account/email creation; acceptance timestamp and legal versions persisted; repeated registration preserves evidence |
| Retention | Expired batches fully drained; exact 30-day boundary handled; recent history, accounts, preferences and votes retained; derived recommendations invalidated; actual least-privilege job role exercised |
| File retention | Expired logs/backups removed, unrelated/recent files preserved, copied backup timestamps respected, old manifest records pruned, file-only cleanup works without a database |
| Flutter suite | **12 passed**, including unchecked agreement, policy navigation, versioned registration payload, offline legal reading and narrow-screen/large-text behavior |
| Dart analysis | Project analysis identified two exporter-only lints; corrected exporter analysis reports no issues; no outstanding analyzer findings |
| App/public-policy parity | Export revision `2026-11-12.1` verified against the current Dart texts |
| Website | All 14 generated files verified; internal links resolve; no externally loaded assets; public policy pages accessible without account/database calls |
| Nginx | Both HTTP-bootstrap and TLS vhosts passed `nginx -t` with official Nginx 1.30.6, temporary test certificates and mapped local paths |
| Compose | Base configuration plus the Nginx override validated with the existing Compose tool |
| Scheduler | `bash -n deploy/install-timers.sh` passed |

The browser webview could not attach to the local preview, so **visual browser
verification was unavailable**. HTML/link/resource checks and Flutter layout tests
are distinct from a desktop/mobile browser screenshot review.

Deploy using [website-deployment.md](website-deployment.md). Production installation
of migrations/grants, the new Nginx vhost, TLS, retention timers and log rotation
remains an operator step. Actual SMTP, remote backup lifecycle and the final store
declarations must match the deployed setup. Store links remain visibly unavailable
until genuine listing URLs are supplied.
