"""Thin wrappers around Kafka (events) and RabbitMQ (work)."""
import asyncio
import logging
from typing import Awaitable, Callable

import aio_pika
import orjson
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from .config import get_settings
from .events import KNOWN_AGENTS, TaskCommand, dumps

log = logging.getLogger(__name__)
settings = get_settings()

EXCHANGE_DLX = "agents.dlx"


# ----------------------------------------------------------------- Kafka
class KafkaPublisher:
    """Producer tuned for durability: acks=all plus idempotence (no duplicates on retry)."""

    def __init__(self) -> None:
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap,
            acks="all",
            enable_idempotence=True,
            linger_ms=5,
        )
        await self._producer.start()

    async def stop(self) -> None:
        if self._producer:
            await self._producer.stop()

    async def send(self, topic: str, key: str, value: dict) -> None:
        # Using the correlation_id as the key keeps all events of one request
        # in the same partition, so they stay in order.
        assert self._producer is not None, "call start() first"
        await self._producer.send_and_wait(topic, value=orjson.dumps(value), key=key.encode())


async def consume_kafka(
    topics: list[str],
    group_id: str,
    handler: Callable[[str, dict], Awaitable[None]],
    stop: asyncio.Event,
) -> None:
    """Read events and call handler(topic, event). The offset is committed only after
    the handler finishes, so a crash means the event is delivered again.
    Handlers must therefore be idempotent (safe to run twice)."""
    consumer = AIOKafkaConsumer(
        *topics,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    log.info("Kafka consumer '%s' listening on %s", group_id, topics)
    try:
        while not stop.is_set():
            batches = await consumer.getmany(timeout_ms=1000, max_records=50)
            for tp, messages in batches.items():
                for m in messages:
                    await _handle_with_retries(handler, m.topic, orjson.loads(m.value))
                await consumer.commit({tp: messages[-1].offset + 1})
    finally:
        await consumer.stop()


async def _handle_with_retries(handler, topic: str, event: dict) -> None:
    for attempt in range(1, 4):
        try:
            await handler(topic, event)
            return
        except Exception:
            log.exception("handler failed on %s (attempt %d/3)", topic, attempt)
            if attempt == 3:
                raise
            await asyncio.sleep(attempt)


# -------------------------------------------------------------- RabbitMQ
def queue_name(agent: str) -> str:
    return f"agent.{agent}"


async def declare_topology(channel: aio_pika.abc.AbstractChannel) -> dict[str, aio_pika.abc.AbstractQueue]:
    """Create the queues. Safe to call many times, as long as every caller uses the same settings.

    For each agent:
      agent.<name>        main work queue (quorum, one queue per agent type)
      agent.<name>.retry  holds failed tasks for a delay, then sends them back to the main queue
      agent.<name>.dlq    dead-letter queue: tasks that ran out of attempts
    """
    dlx = await channel.declare_exchange(EXCHANGE_DLX, aio_pika.ExchangeType.DIRECT, durable=True)
    queues: dict[str, aio_pika.abc.AbstractQueue] = {}
    for agent in KNOWN_AGENTS:
        name = queue_name(agent)
        dlq = await channel.declare_queue(f"{name}.dlq", durable=True)
        await dlq.bind(dlx, routing_key=f"{name}.dlq")
        await channel.declare_queue(
            f"{name}.retry",
            durable=True,
            arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": name},
        )
        queues[agent] = await channel.declare_queue(
            name,
            durable=True,
            arguments={
                "x-queue-type": settings.queue_type,
                "x-dead-letter-exchange": EXCHANGE_DLX,
                "x-dead-letter-routing-key": f"{name}.dlq",
            },
        )
    return queues


async def publish_task(
    channel: aio_pika.abc.AbstractChannel, cmd: TaskCommand, delay_s: float | None = None
) -> None:
    """Put a task on an agent's queue. With delay_s it waits in the retry queue first."""
    routing_key = queue_name(cmd.agent)
    if delay_s:
        # The retry queue holds the message until it expires, then RabbitMQ dead-letters it
        # back to the main queue. (Expiry is checked at the head of the queue, so delays are
        # approximate when different messages have very different delays.)
        routing_key += ".retry"
    message = aio_pika.Message(
        body=dumps(cmd),
        content_type="application/json",
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        message_id=f"{cmd.task_id}:{cmd.attempt}",
        correlation_id=cmd.correlation_id,
        expiration=delay_s if delay_s else None,
    )
    await channel.default_exchange.publish(message, routing_key=routing_key)
