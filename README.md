# PythonDanceMusic

For **dancesongs.vain-software.de** on the existing shared Nginx server, follow
the [website and legal release deployment guide](docs/website-deployment.md).
`website/` contains the advertising site and public policy pages. Build it with
`python -m scripts.build_website`; registration records versioned terms acceptance,
and independent retention jobs enforce the 30-day history policy.

The canonical mobile API is `backend:app`. See the required
[step-by-step server deployment guide](docs/server-deployment.md),
[v1 contract](docs/contract.md) and [verification record](docs/verification.md).
Flutter recognizes audio with ShazamKit and sends artist/title JSON; this API
serves the existing enriched database and never receives recordings or runs paid
enrichment during requests. Optional accounts own sessions, preferences, feedback
and consented click/recognition history.

For API/jobs install `requirements-api.txt` (Python 3.12.10, Prisma 0.15.0), set
`DATABASE_URL`, and run `prisma generate`. Use `requirements-test.txt` plus the
disposable `deploy/compose.test.yaml` for integration tests. Do not reset/push the
populated database; follow the adoption procedure in the guide. Historical desktop
experiments below are separate from the API image.

Python Program that takes a song and gives you a suitable dance

Libraries:
- shazamio, sounddevice, asyncio, soundfile, tkinter

Functions:
1. Record Audio and searches for Song in Shazam-Database, searches Song in tanzmusik-online.de Database, output dances
2. Give Song and Singer, searches Song in tanzmusik-online.de Database, output dances

TODO:
- better Layout and Status-Info-Display, also resizing if parent-Window is resized
