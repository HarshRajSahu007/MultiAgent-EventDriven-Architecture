-- Applied automatically the first time the Postgres container starts.

-- One row per request. The orchestrator is the only writer after the first insert.
CREATE TABLE IF NOT EXISTS requests (
    correlation_id  UUID PRIMARY KEY,
    user_id         TEXT        NOT NULL,
    tenant_id       TEXT        NOT NULL,
    idempotency_key TEXT,
    status          TEXT        NOT NULL DEFAULT 'pending',  -- pending | running | completed | failed
    payload         JSONB       NOT NULL,
    plan            JSONB       NOT NULL DEFAULT '[]',       -- ["research", "summarizer"]
    current_step    INT         NOT NULL DEFAULT 0,
    hop_count       INT         NOT NULL DEFAULT 0,
    tokens_used     INT         NOT NULL DEFAULT 0,
    result          JSONB,
    error           TEXT,
    deadline        TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Client retries with the same Idempotency-Key must not create a second request.
CREATE UNIQUE INDEX IF NOT EXISTS requests_idempotency
    ON requests (user_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS requests_open_deadline
    ON requests (deadline)
    WHERE status IN ('pending', 'running');

-- Output of each finished step (kept for debugging and audit).
CREATE TABLE IF NOT EXISTS step_results (
    correlation_id UUID        NOT NULL,
    step           INT         NOT NULL,
    agent          TEXT        NOT NULL,
    output         JSONB       NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (correlation_id, step)
);

-- Outbox pattern: events are written here in the SAME transaction as the state
-- change, then a relay copies them to Kafka. State and events can never drift apart.
CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL PRIMARY KEY,
    topic        TEXT        NOT NULL,
    key          TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS outbox_unpublished
    ON outbox (id)
    WHERE published_at IS NULL;
