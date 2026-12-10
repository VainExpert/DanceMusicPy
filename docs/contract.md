# Integration contract v1

`backend:app` is the only API entry point. Start it with `uvicorn backend:app`.
`/openapi.json` is the generated authoritative request/response schema; export it
with `python -m scripts.export_contract`. Flutter shares `docs/fixtures/song.json`.
All content is read from the adopted enriched database. Requests never scrape,
enrich, invoke generation commands, accept recordings, or create guest identities.

Identity normalization is Unicode NFKC, Unicode case folding and whitespace
collapse. Punctuation, slashes, accents and recording/version qualifiers remain.
Canonical display strings are unchanged. Exact artist/title wins only if unique;
otherwise normalized matching must be unique. No provider mapping or aliases are
currently trusted, so provider IDs and album hints do not override artist/title.
Ambiguity is HTTP 409 with at most ten full `candidates` and `hasMore`; selecting
a candidate uses its catalog ID. A miss is `404 song_not_found`.

Lists use `items`, `limit`, `offset`, `hasMore`; default 50/max 200. Random and
personal suggestion limits are 1..50. Random uses distinct uniformly sampled row
offsets and bounded indexed queries, without loading the catalog. Public catalog
pages are ordered by ID; chart placement and publication position have ID ties.
No optional-auth response is publicly cached. An explicitly invalid token always
returns 401; only an absent token means guest.
Catalog IDs are positive signed 32-bit integers. Catalog `date` and seasonal
selection dates accept 1900..2200; paginated seasonal catalog requests retain
both the selected date and tag.

Release strings are YYYY, YYYY-MM or YYYY-MM-DD where precision is known. Unknown
legacy precision stays null and the UI labels it unknown. Blank database URL/image
strings become null. Album is `{title}` or null. Missing dances/tags are arrays.
History timestamps are UTC RFC3339 at **millisecond precision**; event inputs must
include a UTC offset and are canonicalized to milliseconds before deduplication.
Calendar months, seasonal defaults and ISO week-years use Europe/Berlin.

Registration: `{email,password,termsAccepted:true,termsVersion,privacyNoticeVersion}`;
`GET /legal` supplies current legal versions and public policy URLs. The server
rejects missing acceptance fields (422), false acceptance (400), and stale terms
or privacy revisions (409). New accounts record the server timestamp and document
versions; repeated registration never rewrites this evidence. Legacy accounts
remain NULL and are not silently considered to have accepted new terms. No blanket
privacy consent is requested or inferred. Login remains `{email,password}`.
Registration uses a 12..128 character password, normalized ASCII
email up to 191 characters. Registration returns 202 with a generic status, sends
a single-use verification link and defaults history collection off. Repeating
registration never changes an existing password. Verification `{token}` is
required before login. `/auth/password/forgot` takes `{email}`; reset takes
`{token,password}` and revokes all devices. Token delivery is SMTP; local tests
intercept delivery or use Mailpit. Tokens and credentials are never returned in
profile DTOs or logs.

Login/refresh return `{accessToken,refreshToken,expiresIn,tokenType:"Bearer"}`.
Access tokens are opaque 384-bit values, stored only as SHA-256 hashes, expire in
15 minutes and are checked against a live device session. Refresh tokens are also
hashed, expire with their session after 30 days, rotate once, and reuse revokes
that device session. Logout revokes the current device immediately. Flutter keeps
only refresh tokens in secure storage; access tokens remain in memory. It has no
guest history upload and no offline event queue. Account switches cancel private
requests, clear gesture deduplication and serialize secure-storage writes.

Legacy `User` rows and votes remain, but a username is not proof of ownership.
Registration creates credentials on a new User row; automatic claiming of legacy
rows is prohibited. An operator may migrate a legacy identity only with separate
verified evidence and a backup. `LogEntry` rows are retained as uncertain legacy
history and are not reclassified as clicks or recognitions. They contribute no
implicit signals and are removed by the owning account's clear/delete action or
the 30-day retention sweep.

`PATCH /me` accepts any subset of `logging`, `recommend`, `language` (en/de),
`recordDuration` (3..30), `selectedDanceIds` (existing IDs, max 50),
`selectedGenres` (max 50 strings, each 1..80). Null means invalid input; omit
unchanged fields. Explicit dance dislikes are current dance feedback, song
dislikes are current song feedback, and genre/dance selection is positive intent.
Normalized genre preferences must also fit their 4,096-character JSON storage
bound; oversized lists fail before any settings are changed.

`POST /me/events` accepts one event or `{events:[...]}` (1..50). Fields:
`clientEventId` UUID, catalog `songId`, `type` song_click/song_recognized,
`occurredAt` offset timestamp and `source` 1..64 restricted context characters.
Past inputs are limited to 7 days, future skew to 5 minutes. Per-event results are
accepted, duplicate, conflict, historyDisabled, songNotFound or invalidTimestamp.
The same user/UUID and identical canonical payload is a duplicate; changed payload
is a conflict. Rendering emits no events; card and external-link gestures emit
one click each. Recognition emits only after unique resolution or user selection.

History off stops storage and excludes earlier implicit history from ranking;
earlier rows remain visible until clear/delete/retention. Personalization off
invalidates personal publications and serves nonPersonalRandom. With history off,
explicit preferences can still personalize. Clear-history removes both event
types and legacy logs and invalidates all personal publications. History retention
defaults to 30 days and rejects settings above 30. A standalone hourly retention
job drains all expired batches independently of recommendation success and
invalidates affected personal publications. History reads exclude expired records;
the configured ranking window is capped at retained history. Accounts, preferences,
current votes and acceptance evidence remain until account deletion.

Scoring `community-implicit-v1`: community = 0.5 + 0.5*scoreSum/(votes+10).
Base quality = .6*songCommunity + .3*mean(clamp(source dance rating/10)) +
.1*mean(associatedDanceCommunity). The same vote-aware formula applies to song and
dance totals; `COMMUNITY_PRIOR_VOTES` configures its positive prior (default 10).
Dislikes decrease community quality. Legacy residual votes are preserved if mathematically
consistent; invalid scales/counts fail the adoption audit for explicit operator
reconciliation. No migration guesses a conversion or deletes old legitimate votes.
Monthly charts use all users' cumulative current feedback from the generation
transaction. The chart label identifies its period; sourceCutoff records the
actual snapshot time, including a backfill. Month-end history is not reconstructed.

Implicit click weight defaults 1, recognition 3, decayed by exp(-ageDays/30).
At most 3 events per song/type/day and 6 total weighted units per song contribute;
the 5,000 newest daily groups bound a profile. Explicit liked songs contribute 5,
selected genres/dances and dance likes 4. Artist/genre/dance similarity weights
are .12/.08/.08 with each feature capped at 6. Explicit negative artist/genre/dance
evidence suppresses conflicting implicit features and applies a penalty. Song
dislikes are hard exclusions, including during API reads before regeneration.
The same community base enters personal rankings. Implicit events never create votes.
Candidates are scanned in 500-row batches with a bounded top-candidate heap,
deterministic song-ID ties and a two-per-artist diversity pass before fallback.

Eligibility does not require `Song.checked`: it is source expert status. Records
with a nonempty identity and no known future release are eligible; missing album,
artwork, genre, links or release does not disqualify them. Seasonal categories
strictly constrain candidates to their SongTag. Month specs support single values,
lists and wrapping ranges. All applicable categories are paginated.

Feedback changes and removals lock user/entity rows and change only the vote delta
and count in one transaction. Transient database failures receive at most three
attempts for this idempotent current-vote operation, including an uncertain commit;
retries cannot add a second vote. Account deletion subtracts current votes without
touching catalog records or historical chart snapshots. User/scoped publications
and their metadata are replaced atomically under transaction-held period row locks.
Personal generation holds the user lock to serialize opt-out, history clear and
deletion. Empty pools and exceptions retain the previous publication. API requests
only mark dirty profiles; systemd owns recurring command execution.

Recommendation sources are personal, guestRandom, nonPersonalRandom and
coldStartRandom; `/recommendations/global` is the separate published category view.
Personal results expose actual ISO year/week, generation cutoff and profileDirty.
Random results have null generation. Missing explicit periods are empty, never
silently replaced by another month/week. Rate limits are 10 auth/180 other requests
per minute/IP/worker, with bounded limiter memory and Retry-After. Deploy one API
worker or move the limiter to a shared edge store before scaling. Requests are
limited to 64 KiB. Errors use `{error:{code,message,requestId,details}}`.
