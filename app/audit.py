"""Example of an extra Kafka consumer. It subscribes to the same topics as the
orchestrator (its own consumer group, so it never interferes) and just logs every event.
Logging, metrics and audit services can all be built this way."""
import asyncio
import logging
import signal

from .core.bus import consume_kafka
from .core.events import ALL_TOPICS
from .core.telemetry import setup_logging

log = logging.getLogger("audit")


async def record(topic: str, event: dict) -> None:
    log.info(
        "AUDIT topic=%s correlation_id=%s user=%s tenant=%s hop=%s data_keys=%s",
        topic, event.get("correlation_id"), event.get("user_id"), event.get("tenant_id"),
        event.get("hop_count"), sorted(event.get("data", {})),
    )


async def main() -> None:
    setup_logging()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await consume_kafka(ALL_TOPICS, "audit", record, stop)


if __name__ == "__main__":
    asyncio.run(main())
