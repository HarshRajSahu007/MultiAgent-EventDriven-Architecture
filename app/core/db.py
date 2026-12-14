"""Postgres access, the outbox relay, and Redis notifications for request state."""
import asyncio
import logging
import time
from datetime import datetime

import asyncpg
import orjson
from redis.asyncio import Redis

from .bus import KafkaPublisher
from .config import get_settings
from .events import Envelope

log = logging.getLogger(__name__)
settings = get_settings()

TERMINAL = {"completed", "failed"}


# -------------------------------------------------------------- Postgres
async def _init_connection(conn: asyncpg.Connection) -> None:
    # Lets us pass Python dicts/lists to JSONB columns and get them back as dicts/lists.
    await conn.set_type_codec(
        "jsonb",
        encoder=lambda v: orjson.dumps(v).decode(),
        decoder=orjson.loads,
        schema="pg_catalog",
    )


async def create_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(settings.postgres_dsn, min_size=1, max_size=10, init=_init_connection)


# ---------------------------------------------------------------- Outbox
async def add_outbox(conn: asyncpg.Connection, topic: str, event: Envelope) -> None:
    """Queue a Kafka event inside the caller's transaction."""
    await conn.execute(
        "INSERT INTO outbox (topic, key, payload) VALUES ($1, $2, $3)",
        topic,
        event.correlation_id,
        event.model_dump(mode="json"),
    )


class OutboxRelay:
    """Copies outbox rows to Kafka. At-least-once: a crash can cause a duplicate event,
    never a lost one. SKIP LOCKED lets several replicas share the work."""

    def __init__(self, pool: asyncpg.Pool, kafka: KafkaPublisher) -> None:
        self.pool = pool
        self.kafka = kafka

    async def run(self, stop: asyncio.Event) -> None:
        last_cleanup = time.monotonic()
        while not stop.is_set():
            sent = 0
            try:
                sent = await self._drain()
                if time.monotonic() - last_cleanup > 300:
                    await self.pool.execute(
                        "DELETE FROM outbox WHERE published_at < now() - interval '1 day'"
                    )
                    last_cleanup = time.monotonic()
            except Exception:
                log.exception("outbox relay error")
                await asyncio.sleep(1)
            if sent == 0:
                try:
                    await asyncio.wait_for(stop.wait(), timeout=settings.outbox_poll_interval_s)
                except asyncio.TimeoutError:
                    pass

    async def _drain(self) -> int:
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    "SELECT id, topic, key, payload FROM outbox WHERE published_at IS NULL "
                    "ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED"
                )
                for r in rows:
                    await self.kafka.send(r["topic"], r["key"], r["payload"])
                if rows:
                    await conn.execute(
                        "UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
                        [r["id"] for r in rows],
                    )
                return len(rows)


# ----------------------------------------------- Request state (DB + Redis)
def _iso(value):
    return value.isoformat() if isinstance(value, datetime) else value


def state_from_row(row: asyncpg.Record) -> dict:
    return {
        "correlation_id": str(row["correlation_id"]),
        "user_id": row["user_id"],
        "tenant_id": row["tenant_id"],
        "status": row["status"],
        "current_step": row["current_step"],
        "total_steps": len(row["plan"]),
        "result": row["result"],
        "error": row["error"],
        "created_at": _iso(row["created_at"]),
        "updated_at": _iso(row["updated_at"]),
    }


def client_view(state: dict) -> dict:
    """What the API user may see (no internal ids)."""
    return {k: v for k, v in state.items() if k not in {"user_id", "tenant_id"}}


async def publish_state(redis: Redis, state: dict) -> None:
    """Notify API replicas after the database transaction has committed."""
    await redis.publish(f"req:{state['correlation_id']}", orjson.dumps(state))


async def load_state(pool: asyncpg.Pool, correlation_id: str) -> dict | None:
    # Postgres is authoritative; notifications can arrive out of order.
    row = await pool.fetchrow("SELECT * FROM requests WHERE correlation_id = $1", correlation_id)
    if row is None:
        return None
    return state_from_row(row)
