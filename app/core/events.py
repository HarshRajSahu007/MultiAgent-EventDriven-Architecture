"""The message formats. Everything that travels through Kafka or RabbitMQ is defined here."""
import uuid
from datetime import datetime, timezone
from typing import Any

import orjson
from pydantic import BaseModel, Field

# Kafka topics = things that HAPPENED
REQUEST_RECEIVED = "request.received"
TASK_COMPLETED = "task.completed"
TASK_FAILED = "task.failed"
REQUEST_COMPLETED = "request.completed"
REQUEST_FAILED = "request.failed"
ALL_TOPICS = [REQUEST_RECEIVED, TASK_COMPLETED, TASK_FAILED, REQUEST_COMPLETED, REQUEST_FAILED]

# Agents that exist. Add a name here when you add a new agent.
KNOWN_AGENTS = ("research", "summarizer")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Envelope(BaseModel):
    """Wrapper around every Kafka event.

    It carries user_id and tenant_id so agents can authorize on them,
    but NEVER the user's raw access token.
    """

    schema_version: int = 1
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str
    correlation_id: str
    user_id: str
    tenant_id: str
    hop_count: int = 0
    timestamp: datetime = Field(default_factory=utcnow)
    data: dict[str, Any] = Field(default_factory=dict)


class TaskCommand(BaseModel):
    """A RabbitMQ message: "agent X, do this"."""

    task_id: str
    correlation_id: str
    user_id: str
    tenant_id: str
    agent: str
    step: int
    hop_count: int
    attempt: int = 0
    max_tokens: int
    deadline_ts: float          # unix time after which the work is pointless
    input: dict[str, Any]


def dumps(obj: BaseModel | dict) -> bytes:
    data = obj.model_dump(mode="json") if isinstance(obj, BaseModel) else obj
    return orjson.dumps(data)
