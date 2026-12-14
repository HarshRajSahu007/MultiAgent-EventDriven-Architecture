"""Worker process for ONE agent type:   python -m app.agents.runner research

Takes tasks from RabbitMQ, runs the agent, reports the outcome to Kafka. To scale,
just start more copies (docker compose up --scale agent-research=3).
"""
import asyncio
import logging
import random
import signal
import sys
import time

import aio_pika
from prometheus_client import start_http_server

from ..core.bus import KafkaPublisher, declare_topology, publish_task
from ..core.config import get_settings
from ..core.events import TASK_COMPLETED, TASK_FAILED, Envelope, TaskCommand
from ..core.guardrails import GuardrailError
from ..core.llm import LLMClient
from ..core.telemetry import LLM_TOKENS, TASK_SECONDS, TASKS, setup_logging, setup_tracing, span
from .base import PermanentError
from .registry import AGENTS

settings = get_settings()
log = logging.getLogger("agent")


class Worker:
    def __init__(self, agent_name: str, agent, kafka: KafkaPublisher, channel) -> None:
        self.name = agent_name
        self.agent = agent
        self.kafka = kafka
        self.channel = channel

    def _event(self, event_type: str, cmd: TaskCommand, data: dict) -> dict:
        env = Envelope(
            event_type=event_type,
            correlation_id=cmd.correlation_id,
            user_id=cmd.user_id,
            tenant_id=cmd.tenant_id,
            hop_count=cmd.hop_count,
            data={"agent": self.name, "step": cmd.step, "task_id": cmd.task_id, **data},
        )
        return env.model_dump(mode="json")

    async def process(self, message: aio_pika.abc.AbstractIncomingMessage) -> None:
        try:
            cmd = TaskCommand.model_validate_json(message.body)
        except Exception:
            log.exception("unreadable task, sending to the dead-letter queue")
            await message.reject(requeue=False)
            return

        started = time.monotonic()
        with span("agent.task", correlation_id=cmd.correlation_id, agent=self.name, step=cmd.step, attempt=cmd.attempt):
            try:
                time_left = cmd.deadline_ts - time.time()
                if time_left <= 0:
                    raise PermanentError("request deadline passed before the task started")
                output = await asyncio.wait_for(
                    self.agent.run(cmd), timeout=min(settings.task_timeout_s, time_left)
                )

            except (GuardrailError, PermanentError) as exc:
                # Retrying will not help: report failure and acknowledge the message.
                await self._report_failure(cmd, exc)
                await message.ack()
                TASKS.labels(self.name, "rejected").inc()
                return

            except Exception as exc:
                if cmd.attempt + 1 < settings.task_max_attempts:
                    delay = settings.retry_base_delay_s * (2 ** cmd.attempt) * random.uniform(0.5, 1.5)
                    log.warning("task %s failed (%r); retry %d in %.1fs", cmd.task_id, exc, cmd.attempt + 1, delay)
                    await publish_task(self.channel, cmd.model_copy(update={"attempt": cmd.attempt + 1}), delay_s=delay)
                    await message.ack()
                    TASKS.labels(self.name, "retried").inc()
                else:
                    log.error("task %s failed for good: %r", cmd.task_id, exc)
                    await self._report_failure(cmd, exc)
                    await message.reject(requeue=False)  # goes to agent.<name>.dlq for inspection
                    TASKS.labels(self.name, "dead_lettered").inc()
                return

            # Success. Tell Kafka FIRST, acknowledge after: if we crash in between, the task runs
            # again and the orchestrator ignores the duplicate result.
            await self.kafka.send(
                TASK_COMPLETED,
                cmd.correlation_id,
                self._event(
                    TASK_COMPLETED,
                    cmd,
                    {
                        "output": {"text": output.text},
                        "input_tokens": output.input_tokens,
                        "output_tokens": output.output_tokens,
                    },
                ),
            )
            await message.ack()
            TASKS.labels(self.name, "completed").inc()
            TASK_SECONDS.labels(self.name).observe(time.monotonic() - started)
            LLM_TOKENS.labels(self.name, "input").inc(output.input_tokens)
            LLM_TOKENS.labels(self.name, "output").inc(output.output_tokens)

    async def _report_failure(self, cmd: TaskCommand, exc: Exception) -> None:
        await self.kafka.send(
            TASK_FAILED,
            cmd.correlation_id,
            self._event(TASK_FAILED, cmd, {"error": f"{type(exc).__name__}: {exc}"[:500]}),
        )


async def main(agent_name: str) -> None:
    if agent_name not in AGENTS:
        sys.exit(f"unknown agent '{agent_name}'. Choose from: {', '.join(AGENTS)}")

    setup_logging()
    setup_tracing(f"agent-{agent_name}")
    start_http_server(settings.metrics_port)

    kafka = KafkaPublisher()
    await kafka.start()
    rabbit = await aio_pika.connect_robust(settings.rabbitmq_url)
    channel = await rabbit.channel()
    await channel.set_qos(prefetch_count=settings.prefetch_count)  # max unacknowledged tasks per worker
    queues = await declare_topology(channel)

    worker = Worker(agent_name, AGENTS[agent_name](LLMClient()), kafka, channel)

    # Track tasks in progress so shutdown can wait for them.
    in_flight = 0
    idle = asyncio.Event()
    idle.set()

    async def on_message(message: aio_pika.abc.AbstractIncomingMessage) -> None:
        nonlocal in_flight
        in_flight += 1
        idle.clear()
        try:
            await worker.process(message)
        except Exception:
            log.exception("unexpected error; message will be redelivered")
            await message.nack(requeue=True)
        finally:
            in_flight -= 1
            if in_flight == 0:
                idle.set()

    consumer_tag = await queues[agent_name].consume(on_message)
    log.info("agent '%s' ready (prefetch=%d)", agent_name, settings.prefetch_count)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()

    # Graceful shutdown: take no new tasks, let running ones finish. Anything unfinished
    # is returned to the queue by RabbitMQ when we disconnect.
    log.info("shutting down, waiting for %d task(s)", in_flight)
    await queues[agent_name].cancel(consumer_tag)
    try:
        await asyncio.wait_for(idle.wait(), timeout=settings.task_timeout_s)
    except asyncio.TimeoutError:
        log.warning("gave up waiting; unfinished tasks will be redelivered")
    await kafka.stop()
    await rabbit.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python -m app.agents.runner <agent-name>")
    asyncio.run(main(sys.argv[1]))
