"""One-time setup: create the Kafka topics and RabbitMQ queues, then exit."""
import asyncio
import logging

import aio_pika
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from .core.bus import declare_topology
from .core.config import get_settings
from .core.events import ALL_TOPICS
from .core.telemetry import setup_logging

settings = get_settings()
log = logging.getLogger("init")


async def create_topics() -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await admin.start()
    try:
        existing = set(await admin.list_topics())
        new = [
            NewTopic(
                name=topic,
                num_partitions=settings.kafka_partitions,
                replication_factor=settings.kafka_replication,
                topic_configs={"min.insync.replicas": str(settings.kafka_min_isr)},
            )
            for topic in ALL_TOPICS
            if topic not in existing
        ]
        if new:
            await admin.create_topics(new)
        log.info("Kafka topics ready: %s", ALL_TOPICS)
    finally:
        await admin.close()


async def create_queues() -> None:
    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    async with connection:
        channel = await connection.channel()
        await declare_topology(channel)
    log.info("RabbitMQ queues ready")


async def main() -> None:
    setup_logging()
    await create_topics()
    await create_queues()


if __name__ == "__main__":
    asyncio.run(main())
