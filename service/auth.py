"""Opaque, hashed account sessions. Refresh replay revokes the affected device."""
import asyncio
from datetime import timedelta
from email.message import EmailMessage
import hashlib
import secrets
import smtplib
import ssl
from urllib.parse import urlencode
from uuid import uuid4

from argon2 import PasswordHasher
from argon2.exceptions import VerificationError, InvalidHashError
from fastapi import APIRouter, Depends, Request

from .db import one
from .domain import utcnow
from .errors import APIError
from .models import Credentials, Registration, Identity, Token, Refresh, Reset, SessionDTO, StatusDTO
from .legal import LEGAL_VERSION

router = APIRouter(prefix="/auth", tags=["accounts"])
hasher = PasswordHasher(time_cost=3, memory_cost=65536, parallelism=2)
_dummy = hasher.hash(secrets.token_urlsafe(24))


def digest(token):
    return hashlib.sha256(token.encode()).hexdigest()


def opaque():
    return secrets.token_urlsafe(48)


async def current(request: Request):
    header = request.headers.get("authorization")
    if header is None:
        return None
    if not header.startswith("Bearer ") or not 32 <= len(header[7:]) <= 256:
        raise APIError(401, "invalid_auth", "Sign in again.")
    row = await one(request.app.state.db.client,
        "SELECT u.*, a.email, a.verified, s.id AS sessionId FROM sessions s "
        "JOIN accounts a ON a.userId=s.userId JOIN users u ON u.id=a.userId "
        "WHERE s.accessHash=? AND s.accessExpiresAt>UTC_TIMESTAMP(3) "
        "AND s.expiresAt>UTC_TIMESTAMP(3) AND s.revokedAt IS NULL AND a.verified=true", digest(header[7:]))
    if not row:
        raise APIError(401, "invalid_auth", "Sign in again.")
    request.state.user = row
    return row


async def required(user=Depends(current)):
    if user is None:
        raise APIError(401, "login_required", "Sign in to continue.")
    return user


def _send(settings, email, subject, link):
    if not settings.smtp_host:
        raise APIError(503, "mail_unavailable", "Account mail is temporarily unavailable.")
    msg = EmailMessage()
    msg["From"], msg["To"], msg["Subject"] = settings.mail_from, email, subject
    msg.set_content(f"{subject}\n\nOpen this link in DanceMusic:\n{link}\n\nIf you did not request this, ignore this email.")
    with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=10) as smtp:
        if settings.smtp_tls:
            smtp.starttls(context=ssl.create_default_context())
        if settings.smtp_user:
            smtp.login(settings.smtp_user, settings.smtp_password)
        smtp.send_message(msg)


async def mail_token(request, tx, account, purpose):
    token = opaque()
    now = utcnow()
    # Only the hash is persisted; delivery happens before transaction commit.
    await tx.accounttoken.update_many(where={"userId": account.userId, "purpose": purpose, "usedAt": None}, data={"usedAt": now})
    await tx.accounttoken.create(data={"hash": digest(token), "userId": account.userId, "purpose": purpose,
                                       "expiresAt": now + timedelta(hours=24 if purpose == "verify" else 1)})
    link = request.app.state.settings.app_link + "?" + urlencode({"action": purpose, "token": token})
    try:
        await asyncio.to_thread(_send, request.app.state.settings, account.email,
                                "Verify your DanceMusic email" if purpose == "verify" else "Reset your DanceMusic password", link)
    except APIError:
        raise
    except Exception:
        raise APIError(503, "mail_unavailable", "Account mail is temporarily unavailable.") from None


@router.post("/register", status_code=202, response_model=StatusDTO)
async def register(data: Registration, request: Request):
    if not data.termsAccepted:
        raise APIError(400, 'terms_acceptance_required', 'Read and accept the terms before creating an account.')
    if data.termsVersion != LEGAL_VERSION or data.privacyNoticeVersion != LEGAL_VERSION:
        raise APIError(409, 'legal_version_changed', 'The legal documents have changed. Update the app to read the current documents before registering.')
    password_hash = await asyncio.to_thread(hasher.hash, data.password)
    db = request.app.state.db
    async with db.transaction(seconds=30) as tx:
        account = await tx.account.find_unique(where={"email": data.email})
        if not account:
            user = await tx.user.create(data={"username": "account_" + uuid4().hex, "logging": False, "recommend": True})
            account = await tx.account.create(data={"userId": user.id, "email": data.email, "passwordHash": password_hash,
                'termsVersion': LEGAL_VERSION, 'termsAcceptedAt': utcnow(), 'privacyNoticeVersion': LEGAL_VERSION})
            await mail_token(request, tx, account, "verify")
        elif not account.verified:
            await mail_token(request, tx, account, "verify")
    return {"status": "Check your email if this address can be registered."}


async def new_session(request, tx, user_id):
    now, access, refresh, sid = utcnow(), opaque(), opaque(), str(uuid4())
    cfg = request.app.state.settings
    expires = now + timedelta(days=cfg.refresh_days)
    await tx.session.create(data={"id": sid, "userId": user_id, "accessHash": digest(access),
                                  "accessExpiresAt": now + timedelta(minutes=cfg.access_minutes), "expiresAt": expires})
    await tx.refreshtoken.create(data={"hash": digest(refresh), "sessionId": sid, "expiresAt": expires})
    return {"accessToken": access, "refreshToken": refresh, "expiresIn": cfg.access_minutes * 60}


@router.post("/login", response_model=SessionDTO)
async def login(data: Credentials, request: Request):
    account = await request.app.state.db.client.account.find_unique(where={"email": data.email})
    def verify():
        try:
            return hasher.verify(account.passwordHash if account else _dummy, data.password)
        except (VerificationError, InvalidHashError):
            return False
    valid = await asyncio.to_thread(verify)
    if not valid or not account:
        raise APIError(401, "invalid_credentials", "Email or password is incorrect.")
    if not account.verified:
        raise APIError(403, "verification_required", "Verify your email before signing in.")
    async with request.app.state.db.transaction() as tx:
        # Lock credentials so a simultaneous reset cannot leave a valid new session.
        row = await one(tx, "SELECT passwordHash FROM accounts WHERE userId=? FOR UPDATE", account.userId)
        if not row or row["passwordHash"] != account.passwordHash:
            raise APIError(401, "invalid_credentials", "Email or password is incorrect.")
        if hasher.check_needs_rehash(account.passwordHash):
            await tx.account.update(where={"userId": account.userId}, data={"passwordHash": await asyncio.to_thread(hasher.hash, data.password)})
        return await new_session(request, tx, account.userId)


@router.post("/refresh", response_model=SessionDTO)
async def refresh(data: Refresh, request: Request):
    result = None
    # Find only the session hint outside the transaction, so its first snapshot read
    # happens after the session lock. Repeatable-read must not reuse an earlier token view.
    hint = await request.app.state.db.client.refreshtoken.find_unique(where={"hash": digest(data.refreshToken)})
    if not hint:
        raise APIError(401, "invalid_auth", "Sign in again.")
    async with request.app.state.db.transaction() as tx:
        session = await one(tx, "SELECT id FROM sessions WHERE id=? FOR UPDATE", hint.sessionId)
        if session:
            await tx.query_raw("SELECT hash FROM refresh_tokens WHERE hash=? FOR UPDATE", digest(data.refreshToken))
            token = await tx.refreshtoken.find_unique(where={"hash": digest(data.refreshToken)}, include={"session": True})
            now = utcnow()
            if token and session and token.usedAt is not None:
                await tx.session.update(where={"id": token.sessionId}, data={"revokedAt": now})
            elif token and session and token.session.revokedAt is None and token.expiresAt > now and token.session.expiresAt > now:
                access, raw = opaque(), opaque()
                await tx.refreshtoken.update(where={"hash": token.hash}, data={"usedAt": now})
                await tx.refreshtoken.create(data={"hash": digest(raw), "sessionId": token.sessionId, "expiresAt": token.session.expiresAt})
                await tx.session.update(where={"id": token.sessionId}, data={"accessHash": digest(access),
                    "accessExpiresAt": now + timedelta(minutes=request.app.state.settings.access_minutes)})
                result = {"accessToken": access, "refreshToken": raw, "expiresIn": request.app.state.settings.access_minutes * 60}
    if not result:
        raise APIError(401, "invalid_auth", "Sign in again.")
    return result


@router.post("/logout", response_model=StatusDTO)
async def logout(request: Request, user=Depends(required)):
    await request.app.state.db.client.session.update(where={"id": user["sessionId"]}, data={"revokedAt": utcnow()})
    return {"status": "signedOut"}


@router.post("/verify-email", response_model=StatusDTO)
async def verify_email(data: Token, request: Request):
    async with request.app.state.db.transaction() as tx:
        token = await one(tx, "SELECT * FROM account_tokens WHERE hash=? AND purpose='verify' "
                              "AND usedAt IS NULL AND expiresAt>UTC_TIMESTAMP(3) FOR UPDATE", digest(data.token))
        if not token:
            raise APIError(400, "invalid_token", "This link is invalid or expired.")
        await tx.accounttoken.update(where={"hash": token["hash"]}, data={"usedAt": utcnow()})
        await tx.account.update(where={"userId": token["userId"]}, data={"verified": True})
    return {"status": "verified"}


@router.post("/password/forgot", status_code=202, response_model=StatusDTO)
async def forgot(data: Identity, request: Request):
    async with request.app.state.db.transaction(seconds=30) as tx:
        account = await tx.account.find_unique(where={"email": data.email})
        if account:
            await mail_token(request, tx, account, "reset" if account.verified else "verify")
    return {"status": "If the account exists, a recovery email has been sent."}


@router.post("/password/reset", response_model=StatusDTO)
async def reset(data: Reset, request: Request):
    password_hash = await asyncio.to_thread(hasher.hash, data.password)
    async with request.app.state.db.transaction() as tx:
        token = await one(tx, "SELECT * FROM account_tokens WHERE hash=? AND purpose='reset' "
                              "AND usedAt IS NULL AND expiresAt>UTC_TIMESTAMP(3) FOR UPDATE", digest(data.token))
        if not token:
            raise APIError(400, "invalid_token", "This link is invalid or expired.")
        await tx.account.update(where={"userId": token["userId"]}, data={"passwordHash": password_hash})
        await tx.accounttoken.update_many(where={"userId": token["userId"], "purpose": "reset", "usedAt": None}, data={"usedAt": utcnow()})
        await tx.session.update_many(where={"userId": token["userId"]}, data={"revokedAt": utcnow()})
    return {"status": "passwordReset"}
