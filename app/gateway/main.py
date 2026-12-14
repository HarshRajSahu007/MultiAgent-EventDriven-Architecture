"""The API (gateway). Stateless: run as many replicas as you like behind a load balancer.

It validates the caller, applies limits, writes the initial 'pending' request plus a
request.received outbox event in ONE transaction, and then only reads state.
"""
import asyncio
import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Literal

import aio_pika
import jwt
import orjson
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field
from prometheus_client import make_asgi_app
from redis.asyncio import Redis

from ..core.bus import KafkaPublisher, queue_name
from ..core.config import get_settings
from ..core.db import (
    TERMINAL,
    OutboxRelay,
    add_outbox,
    client_view,
    create_pool,
    load_state,
    state_from_row,
)
from ..core.events import KNOWN_AGENTS, REQUEST_RECEIVED, Envelope, utcnow
from ..core.guardrails import GuardrailError, ModerationError, moderate_input, screen_input
from ..core.telemetry import HTTP_REQUESTS, setup_logging, setup_tracing, span
from .auth import Principal, get_principal, validate_auth_configuration

settings = get_settings()
log = logging.getLogger("gateway")


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging()
    setup_tracing("gateway")
    validate_auth_configuration()
    if settings.auth_mode == "dev":
        log.warning("AUTH_MODE=dev: tokens are signed with a shared secret. Do not use in production.")

    app.state.pool = await create_pool()
    app.state.redis = Redis.from_url(settings.redis_url, decode_responses=False)
    app.state.kafka = KafkaPublisher()
    await app.state.kafka.start()
    app.state.rabbit = await aio_pika.connect_robust(settings.rabbitmq_url)
    app.state.depth = 0
    app.state.depth_checked = 0.0

    stop = asyncio.Event()
    relay_task = asyncio.create_task(OutboxRelay(app.state.pool, app.state.kafka).run(stop))
    try:
        yield
    finally:
        stop.set()
        await relay_task
        await app.state.kafka.stop()
        await app.state.rabbit.close()
        await app.state.redis.aclose()
        await app.state.pool.close()


app = FastAPI(title="Agent Gateway", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())

try:  # optional: automatic spans for every HTTP request
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    FastAPIInstrumentor.instrument_app(app)
except ImportError:
    pass


@app.middleware("http")
async def limit_request_size(request: Request, call_next):
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > settings.max_request_bytes:
        return JSONResponse({"detail": "request body too large"}, status_code=413)
    return await call_next(request)


# -------------------------------------------------------------- protection
async def enforce_rate_limit(redis: Redis, user_id: str) -> None:
    """Fixed window: at most N requests per user per minute."""
    key = f"rl:{user_id}:{int(time.time() // 60)}"
    count = await redis.incr(key)
    if count == 1:
        await redis.expire(key, 70)
    if count > settings.rate_limit_per_minute:
        raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": "30"})


async def admission_control(app: FastAPI) -> None:
    """Refuse new work when agent queues are already too deep (HTTP 429)."""
    now = time.monotonic()
    if now - app.state.depth_checked > 2:  # look at the queues at most every 2 seconds
        app.state.depth_checked = now
        try:
            channel = await app.state.rabbit.channel()
            try:
                depth = 0
                for agent in KNOWN_AGENTS:
                    q = await channel.declare_queue(queue_name(agent), passive=True)
                    depth = max(depth, q.declaration_result.message_count)
                app.state.depth = depth
            finally:
                await channel.close()
        except Exception:
            log.exception("could not read queue depth; letting the request through")
            app.state.depth = 0
    if app.state.depth > settings.admission_max_queue_depth:
        HTTP_REQUESTS.labels("overloaded").inc()
        raise HTTPException(429, "system is busy, try again shortly", headers={"Retry-After": "5"})


# --------------------------------------------------------------------- API
class CreateRequest(BaseModel):
    prompt: str = Field(min_length=1, max_length=settings.max_prompt_chars)
    # Optional: which agents to run, in order. Default plan: research -> summarizer.
    agents: list[Literal["research", "summarizer"]] | None = Field(default=None, max_length=5)


@app.post("/requests", status_code=202)
async def create_request(
    body: CreateRequest,
    request: Request,
    response: Response,
    principal: Principal = Depends(get_principal),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", max_length=128),
):
    state = request.app.state
    await enforce_rate_limit(state.redis, principal.user_id)
    await admission_control(request.app)

    try:
        prompt = screen_input(body.prompt, settings.max_prompt_chars)
        await moderate_input(prompt)
    except GuardrailError as exc:
        HTTP_REQUESTS.labels("rejected").inc()
        raise HTTPException(422, str(exc))
    except ModerationError:
        log.exception("input moderation failed")
        raise HTTPException(503, "input moderation is unavailable")

    correlation_id = str(uuid.uuid4())
    deadline = utcnow() + timedelta(seconds=settings.request_timeout_s)
    payload = {"prompt": prompt, "agents": body.agents}

    with span("gateway.create_request", correlation_id=correlation_id):
        async with state.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    INSERT INTO requests (correlation_id, user_id, tenant_id, idempotency_key, payload, deadline)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (user_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
                    RETURNING *
                    """,
                    correlation_id, principal.user_id, principal.tenant_id, idempotency_key, payload, deadline,
                )
                if row is not None:
                    await add_outbox(
                        conn,
                        REQUEST_RECEIVED,
                        Envelope(
                            event_type=REQUEST_RECEIVED,
                            correlation_id=correlation_id,
                            user_id=principal.user_id,
                            tenant_id=principal.tenant_id,
                            data={"agents": body.agents, "prompt_chars": len(prompt)},
                        ),
                    )
        if row is None:
            # Same Idempotency-Key seen before: return the original request instead of making a new one.
            existing = await state.pool.fetchrow(
                "SELECT * FROM requests WHERE user_id = $1 AND idempotency_key = $2",
                principal.user_id, idempotency_key,
            )
            if existing is None or existing["tenant_id"] != principal.tenant_id:
                raise HTTPException(409, "idempotency key is unavailable")
            response.status_code = 200
            HTTP_REQUESTS.labels("duplicate").inc()
            return client_view(state_from_row(existing))

    new_state = state_from_row(row)
    HTTP_REQUESTS.labels("accepted").inc()
    return client_view(new_state)


async def _get_owned_state(app: FastAPI, correlation_id: uuid.UUID, principal: Principal) -> dict:
    state = await load_state(app.state.pool, str(correlation_id))
    # 404 (not 403) so nobody can probe which ids exist.
    if state is None or state["user_id"] != principal.user_id or state["tenant_id"] != principal.tenant_id:
        raise HTTPException(404, "request not found")
    return state


@app.get("/requests/{correlation_id}")
async def get_request(correlation_id: uuid.UUID, request: Request, principal: Principal = Depends(get_principal)):
    return client_view(await _get_owned_state(request.app, correlation_id, principal))


def _sse(data: dict) -> bytes:
    return b"data: " + orjson.dumps(data) + b"\n\n"


@app.get("/requests/{correlation_id}/events")
async def stream_request(correlation_id: uuid.UUID, request: Request, principal: Principal = Depends(get_principal)):
    """Server-Sent Events: the client keeps one connection open and we push updates.
    Redis pub/sub lets ANY gateway replica serve a client, whichever replica created the request."""
    redis: Redis = request.app.state.redis
    channel = f"req:{correlation_id}"
    pubsub = redis.pubsub()
    await pubsub.subscribe(channel)  # subscribe first so no update can slip through
    try:
        current = await _get_owned_state(request.app, correlation_id, principal)
    except HTTPException:
        await pubsub.aclose()
        raise

    async def events():
        try:
            last = client_view(current)
            yield _sse(last)
            if last["status"] in TERMINAL:
                return
            while not await request.is_disconnected():
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=15.0)
                # Redis pub/sub is lossy, so refresh from Postgres even on a timeout.
                update = client_view(await _get_owned_state(request.app, correlation_id, principal))
                if update != last:
                    yield _sse(update)
                    last = update
                elif message is None:
                    yield b": keepalive\n\n"
                if update["status"] in TERMINAL:
                    return
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    return StreamingResponse(
        events(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    )


# ------------------------------------------------------------------ health
@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/readyz")
async def readyz(request: Request):
    await request.app.state.pool.fetchval("SELECT 1")
    await request.app.state.redis.ping()
    return {"status": "ready"}


# ------------------------------------------------------- dev-only helpers
if settings.auth_mode == "dev":

    @app.get("/dev/token")
    async def dev_token(user: str = "alice", tenant: str = "acme"):
        """LOCAL TESTING ONLY. In production your identity provider issues tokens."""
        now = int(time.time())
        token = jwt.encode(
            {"sub": user, "tenant_id": tenant, "scope": settings.required_scope, "iat": now, "exp": now + 3600},
            settings.jwt_secret,
            algorithm="HS256",
        )
        return {"access_token": token, "token_type": "bearer", "expires_in": 3600}
