"""The orchestrator: the brain. It is the only consumer that makes decisions and the
only writer of request state (after the gateway's first 'pending' write).

Agents never talk to each other. Every hop goes: agent -> Kafka -> orchestrator -> RabbitMQ -> next agent.

Delivery is at-least-once, so every handler checks the current state first and ignores
events that no longer apply (duplicates, late arrivals).
"""
import asyncio
import logging
import signal

import aio_pika
from prometheus_client import start_http_server
from redis.asyncio import Redis

from ..core.bus import KafkaPublisher, consume_kafka, declare_topology, publish_task
from ..core.config import get_settings
from ..core.db import OutboxRelay, add_outbox, create_pool, publish_state, state_from_row
from ..core.events import (
    KNOWN_AGENTS,
    REQUEST_COMPLETED,
    REQUEST_FAILED,
    REQUEST_RECEIVED,
    TASK_COMPLETED,
    TASK_FAILED,
    Envelope,
    TaskCommand,
    utcnow,
)
from ..core.telemetry import ORCH_EVENTS, REQUESTS_FINISHED, setup_logging, setup_tracing, span

settings = get_settings()
log = logging.getLogger("orchestrator")

DEFAULT_PLAN = ["research", "summarizer"]


def plan_request(payload: dict) -> list[str]:
    """Decide which agents handle a request, in order.
    This is the place to put smarter routing (rules, or an LLM that picks the agents)."""
    agents = payload.get("agents") or DEFAULT_PLAN
    unknown = [a for a in agents if a not in KNOWN_AGENTS]
    if unknown:
        raise ValueError(f"unknown agents in plan: {unknown}")
    if len(agents) > settings.max_hops:
        raise ValueError("plan is longer than max_hops")
    return list(agents)


class Orchestrator:
    def __init__(self, pool, redis: Redis, channel: aio_pika.abc.AbstractChannel) -> None:
        self.pool = pool
        self.redis = redis
        self.channel = channel

    # ---------------------------------------------------------- entry point
    async def handle(self, topic: str, event: dict) -> None:
        env = Envelope.model_validate(event)
        ORCH_EVENTS.labels(topic).inc()
        with span("orchestrator.handle", correlation_id=env.correlation_id, topic=topic):
            if topic == REQUEST_RECEIVED:
                state = await self._on_received(env)
            elif topic == TASK_COMPLETED:
                state = await self._on_task_completed(env)
            elif topic == TASK_FAILED:
                state = await self._on_task_failed(env)
            else:
                return
        if state is not None:  # after the DB commit: update the cache and notify SSE listeners
            await publish_state(self.redis, state)

    # ------------------------------------------------------------- handlers
    async def _on_received(self, env: Envelope) -> dict | None:
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "SELECT * FROM requests WHERE correlation_id = $1 FOR UPDATE", env.correlation_id
                )
                if row is None or row["status"] != "pending":
                    return None  # duplicate event, already handled

                try:
                    plan = plan_request(row["payload"])
                except ValueError as exc:
                    return await self._fail(conn, row, str(exc))

                await self._dispatch(row, plan, step=0, hop_count=1, previous=None)
                updated = await conn.fetchrow(
                    "UPDATE requests SET status='running', plan=$2, current_step=0, hop_count=1, updated_at=now() "
                    "WHERE correlation_id=$1 RETURNING *",
                    row["correlation_id"], plan,
                )
                return state_from_row(updated)

    async def _on_task_completed(self, env: Envelope) -> dict | None:
        step = env.data["step"]
        output = env.data["output"]
        used = int(env.data.get("input_tokens", 0)) + int(env.data.get("output_tokens", 0))

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "SELECT * FROM requests WHERE correlation_id = $1 FOR UPDATE", env.correlation_id
                )
                # Ignore duplicates and late events: only the CURRENT step of a RUNNING request counts.
                if row is None or row["status"] != "running" or row["current_step"] != step:
                    return None

                plan = row["plan"]
                total_tokens = row["tokens_used"] + used
                await conn.execute(
                    "INSERT INTO step_results (correlation_id, step, agent, output) VALUES ($1,$2,$3,$4) "
                    "ON CONFLICT DO NOTHING",
                    row["correlation_id"], step, env.data["agent"], output,
                )

                if total_tokens > settings.max_tokens_per_request:
                    return await self._fail(conn, row, "token budget exceeded", total_tokens)
                if utcnow() > row["deadline"]:
                    return await self._fail(conn, row, "request timed out", total_tokens)

                if step + 1 >= len(plan):
                    updated = await conn.fetchrow(
                        "UPDATE requests SET status='completed', result=$2, tokens_used=$3, updated_at=now() "
                        "WHERE correlation_id=$1 RETURNING *",
                        row["correlation_id"], output, total_tokens,
                    )
                    await add_outbox(conn, REQUEST_COMPLETED, self._envelope(REQUEST_COMPLETED, updated, {"tokens": total_tokens}))
                    REQUESTS_FINISHED.labels("completed").inc()
                    return state_from_row(updated)

                hop_count = row["hop_count"] + 1
                if hop_count > settings.max_hops:
                    return await self._fail(conn, row, "too many hops", total_tokens)

                await self._dispatch(row, plan, step=step + 1, hop_count=hop_count, previous=output)
                updated = await conn.fetchrow(
                    "UPDATE requests SET current_step=$2, hop_count=$3, tokens_used=$4, updated_at=now() "
                    "WHERE correlation_id=$1 RETURNING *",
                    row["correlation_id"], step + 1, hop_count, total_tokens,
                )
                return state_from_row(updated)

    async def _on_task_failed(self, env: Envelope) -> dict | None:
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "SELECT * FROM requests WHERE correlation_id = $1 FOR UPDATE", env.correlation_id
                )
                if row is None or row["status"] != "running" or row["current_step"] != env.data.get("step"):
                    return None
                reason = f"agent '{env.data.get('agent')}' failed: {env.data.get('error', 'unknown error')}"
                return await self._fail(conn, row, reason)

    # -------------------------------------------------------------- helpers
    async def _dispatch(self, row, plan: list[str], step: int, hop_count: int, previous: dict | None) -> None:
        """Put the next task on the agent's RabbitMQ queue.

        This runs BEFORE the surrounding DB transaction commits. If we crash in between, Kafka
        redelivers the event and we dispatch again; the duplicate is harmless because
        _on_task_completed only accepts the current step once."""
        task_input: dict = {"prompt": row["payload"]["prompt"]}
        if previous is not None:
            task_input["previous"] = previous
        cid = str(row["correlation_id"])
        cmd = TaskCommand(
            task_id=f"{cid}:{step}",
            correlation_id=cid,
            user_id=row["user_id"],
            tenant_id=row["tenant_id"],
            agent=plan[step],
            step=step,
            hop_count=hop_count,
            max_tokens=settings.max_tokens_per_task,
            deadline_ts=row["deadline"].timestamp(),
            input=task_input,
        )
        await publish_task(self.channel, cmd)

    @staticmethod
    def _envelope(event_type: str, row, data: dict) -> Envelope:
        return Envelope(
            event_type=event_type,
            correlation_id=str(row["correlation_id"]),
            user_id=row["user_id"],
            tenant_id=row["tenant_id"],
            hop_count=row["hop_count"],
            data=data,
        )

    async def _fail(self, conn, row, reason: str, tokens: int | None = None) -> dict:
        updated = await conn.fetchrow(
            "UPDATE requests SET status='failed', error=$2, tokens_used=COALESCE($3, tokens_used), updated_at=now() "
            "WHERE correlation_id=$1 RETURNING *",
            row["correlation_id"], reason, tokens,
        )
        await add_outbox(conn, REQUEST_FAILED, self._envelope(REQUEST_FAILED, updated, {"error": reason}))
        REQUESTS_FINISHED.labels("failed").inc()
        log.warning("request %s failed: %s", row["correlation_id"], reason)
        return state_from_row(updated)

    # ------------------------------------------------------ timeout sweeper
    async def sweep_timeouts(self, stop: asyncio.Event) -> None:
        """Fail requests that passed their deadline (for example because an agent is down)."""
        while not stop.is_set():
            try:
                async with self.pool.acquire() as conn:
                    async with conn.transaction():
                        rows = await conn.fetch(
                            "UPDATE requests SET status='failed', error='request timed out', updated_at=now() "
                            "WHERE correlation_id IN ("
                            "  SELECT correlation_id FROM requests "
                            "  WHERE status IN ('pending','running') AND deadline < now() "
                            "  ORDER BY deadline LIMIT 50 FOR UPDATE SKIP LOCKED"
                            ") RETURNING *"
                        )
                        for r in rows:
                            await add_outbox(conn, REQUEST_FAILED, self._envelope(REQUEST_FAILED, r, {"error": "request timed out"}))
                            REQUESTS_FINISHED.labels("failed").inc()
                for r in rows:
                    await publish_state(self.redis, state_from_row(r))
            except Exception:
                log.exception("timeout sweeper error")
            try:
                await asyncio.wait_for(stop.wait(), timeout=10)
            except asyncio.TimeoutError:
                pass


async def main() -> None:
    setup_logging()
    setup_tracing("orchestrator")
    start_http_server(settings.metrics_port)

    pool = await create_pool()
    redis = Redis.from_url(settings.redis_url, decode_responses=False)
    kafka = KafkaPublisher()
    await kafka.start()
    rabbit = await aio_pika.connect_robust(settings.rabbitmq_url)
    channel = await rabbit.channel()
    await declare_topology(channel)

    orchestrator = Orchestrator(pool, redis, channel)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    tasks = [
        asyncio.create_task(OutboxRelay(pool, kafka).run(stop)),
        asyncio.create_task(orchestrator.sweep_timeouts(stop)),
        asyncio.create_task(
            consume_kafka([REQUEST_RECEIVED, TASK_COMPLETED, TASK_FAILED], "orchestrator", orchestrator.handle, stop)
        ),
    ]
    stop_task = asyncio.create_task(stop.wait())
    log.info("orchestrator started")
    try:
        done, _ = await asyncio.wait([*tasks, stop_task], return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            if task is not stop_task:
                task.result()
                raise RuntimeError("orchestrator background task stopped unexpectedly")
    finally:
        log.info("shutting down")
        stop.set()
        stop_task.cancel()
        await asyncio.gather(*tasks, stop_task, return_exceptions=True)
        await kafka.stop()
        await rabbit.close()
        await redis.aclose()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
