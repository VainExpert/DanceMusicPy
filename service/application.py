from contextlib import asynccontextmanager
import logging
import os
import time
from collections import OrderedDict
from uuid import uuid4
from fastapi import FastAPI, Request, Depends
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException
from prisma.errors import PrismaError, RecordNotFoundError, UniqueViolationError
from .config import Settings
from .db import Database
from .errors import APIError
from . import auth, me, content
from . import legal
from .models import ProviderTokenDTO, StatusDTO, ErrorDTO

logger = logging.getLogger("dancemusic")


class BodyLimit:
    def __init__(self, app, maximum=65536):
        self.app, self.maximum = app, maximum

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        size, messages = 0, []
        while True:
            message = await receive()
            messages.append(message)
            size += len(message.get("body", b""))
            if size > self.maximum:
                response = JSONResponse(status_code=413, content={"error": {"code": "body_too_large", "message": "Request exceeds 64 KiB.", "requestId": str(uuid4()), "details": None}})
                return await response(scope, receive, send)
            if message["type"] == "http.disconnect" or not message.get("more_body", False):
                break
        async def buffered():
            return messages.pop(0) if messages else await receive()
        await self.app(scope, buffered, send)


def create_app(settings=None, database=None):
    from .logging_setup import configure_logging
    configure_logging()
    cfg = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app):
        if app.state.db is None:
            if not cfg.database_url:
                raise RuntimeError("DATABASE_URL must be configured; no embedded database credentials are used")
            app.state.db = Database(cfg.database_url)
        await app.state.db.connect()
        try:
            yield
        finally:
            await app.state.db.disconnect()

    app = FastAPI(title="DanceMusic API", version="1.0.0", lifespan=lifespan,
        responses={code: {"model": ErrorDTO} for code in (400,401,403,404,409,413,422,429,503)})
    app.state.settings, app.state.db = cfg, database
    app.add_middleware(BodyLimit)
    app.add_middleware(CORSMiddleware, allow_origins=list(cfg.origins), allow_credentials=False,
                       allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE"], allow_headers=["Authorization", "Content-Type"])
    buckets = OrderedDict()

    def error(request, status, code, message, details=None):
        return JSONResponse(status_code=status, content={"error": {"code": code, "message": message,
            "requestId": getattr(request.state, "request_id", str(uuid4())), "details": details}},
            headers={"Cache-Control": "no-store"})

    @app.middleware("http")
    async def boundary(request, call_next):
        request.state.request_id = str(uuid4())
        start = time.monotonic()
        # Bounded per-process limiter. Deploy one API worker, and enforce edge limits too.
        ip = request.client.host if request.client else "unknown"
        group = "auth" if "/auth/" in request.url.path else "read"
        key, cap = (ip, group), (10 if group == "auth" else 180)
        now = time.monotonic()
        hits, expiry = buckets.pop(key, (0, now + 60))
        if now > expiry:
            hits, expiry = 0, now + 60
        buckets[key] = (hits + 1, expiry)
        if len(buckets) > 10000:
            buckets.popitem(last=False)
        if hits >= cap and not request.url.path.startswith("/health/"):
            response = error(request, 429, "rate_limited", "Please try again shortly.")
            response.headers["Retry-After"] = str(max(1, int(expiry-now)))
        else:
            try:
                response = await call_next(request)
            except Exception:
                # No request body, query string, exception text, tokens or database URL in logs.
                logger.error("request_failed requestId=%s", request.state.request_id)
                response = error(request, 503, "dependency_unavailable", "Service temporarily unavailable.")
        response.headers["X-Request-ID"] = request.state.request_id
        response.headers["Cache-Control"] = "no-store"  # safe for optional-auth discovery responses too
        logger.info("request requestId=%s status=%s durationMs=%.0f", request.state.request_id, response.status_code, (time.monotonic()-start)*1000)
        return response

    @app.exception_handler(APIError)
    async def api_error(request, exc):
        return error(request, exc.status, exc.code, exc.message, exc.details)

    @app.exception_handler(RequestValidationError)
    async def validation(request, exc):
        return error(request, 422, "validation_error", "Check the supplied fields.",
                     [{"field": ".".join(str(x) for x in item["loc"]), "type": item["type"]} for item in exc.errors()])

    @app.exception_handler(HTTPException)
    async def http_error(request, exc):
        return error(request, exc.status_code, "not_found" if exc.status_code == 404 else "http_error", "Resource unavailable.")

    @app.exception_handler(UniqueViolationError)
    async def unique(request, exc):
        return error(request, 409, "conflict", "This record already exists.")

    @app.exception_handler(RecordNotFoundError)
    async def missing(request, exc):
        return error(request, 404, "not_found", "Record does not exist.")

    @app.exception_handler(PrismaError)
    async def db_error(request, exc):
        meta = getattr(exc, "meta", None)
        logger.warning("database_error requestId=%s errorType=%s prismaCode=%s dbCode=%s", getattr(request.state, "request_id", "unknown"),
                       type(exc).__name__, getattr(exc, "code", None), meta.get("code") if isinstance(meta, dict) else None)
        return error(request, 503, "dependency_unavailable", "Database temporarily unavailable.")

    @app.get("/health/live", response_model=StatusDTO)
    async def live():
        return {"status": "ok"}

    @app.get("/health/ready", response_model=StatusDTO)
    async def ready(request: Request):
        try:
            await request.app.state.db.client.query_raw("SELECT album, lookupKey, releasePrecision FROM songs LIMIT 1")
            await request.app.state.db.client.query_raw("SELECT userId, termsVersion, termsAcceptedAt, privacyNoticeVersion FROM accounts LIMIT 1")
            await request.app.state.db.client.query_raw("SELECT profileRevision FROM users LIMIT 1")
            return {"status": "ready"}
        except Exception:
            raise APIError(503, "not_ready", "Database or schema is not ready.") from None

    @app.get("/api/v1/recognition/token", response_model=ProviderTokenDTO, dependencies=[Depends(auth.current)])
    async def recognition_token():
        import jwt
        from pathlib import Path
        key_file, kid, team = (os.getenv(x, "") for x in ("SHAZAM_KEY_FILE", "SHAZAM_KEY_ID", "SHAZAM_TEAM_ID"))
        if not key_file or not kid or not team:
            raise APIError(503, "recognition_unconfigured", "ShazamKit credentials are not configured.")
        now = int(time.time())
        token = jwt.encode({"iss": team, "iat": now, "exp": now+3600}, Path(key_file).read_text(), algorithm="ES256", headers={"kid": kid})
        return {"developerToken": token, "expiresAt": now+3600}

    app.include_router(auth.router, prefix="/api/v1")
    app.include_router(me.router, prefix="/api/v1")
    app.include_router(content.router, prefix="/api/v1")
    app.include_router(legal.router, prefix="/api/v1")
    app.mount('/', StaticFiles(directory=legal.WEBSITE / 'dist', html=True, check_dir=False), name='website')
    return app
