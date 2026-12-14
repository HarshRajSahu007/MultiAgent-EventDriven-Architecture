# Getting started

This project runs with **Docker Desktop**, its Compose plugin, and Windows PowerShell. No local Python installation is needed. Start Docker Desktop and wait for its engine to be running before using the commands below.

## 1. Configure your key

In PowerShell, from any directory:

```powershell
cd "$HOME\OneDrive\Desktop\search_toolX\event-driven-agents"
Copy-Item .env.example .env
notepad .env
```

In Notepad, set these values and save the file. Replace the placeholder locally; **do not paste your key into chat**:

```dotenv
LLM_PROVIDER=openai
LLM_MODEL=gpt-4o-mini
OPENAI_API_KEY=your-openai-api-key
MODERATION_PROVIDER=openai
OPENAI_MODERATION_MODEL=omni-moderation-latest
```

The key needs API access, available billing/quota, and access to the selected models. Requests can incur charges. Never commit or share `.env`; a project `.gitignore` excludes it. The external moderation call receives text after the basic regex PII redaction, but that redaction is not guaranteed to catch all sensitive data.

To try the system without an API key or model charges instead, keep `LLM_PROVIDER=mock` and `MODERATION_PROVIDER=none`. Mock answers are fake and no external moderation is performed.

## 2. Start the services

```powershell
docker compose version
docker compose up --build -d
docker compose ps -a
docker compose logs init
```

The first build downloads images and Python packages and may take several minutes. `init` should exit with code 0; the other services should be running. If a service has exited or is restarting, inspect it with `docker compose logs <service-name>`. After changing `.env`, run `docker compose up -d` again to recreate affected containers.

## 3. Submit a request

Run these commands in the same PowerShell window:

```powershell
$token = (Invoke-RestMethod "http://localhost:8001/dev/token?user=alice&tenant=acme").access_token
$headers = @{
    Authorization = "Bearer $token"
    "Idempotency-Key" = [guid]::NewGuid().ToString()
}
$body = @{ prompt = "Explain how Kafka and RabbitMQ differ for an agent system." } | ConvertTo-Json
$request = Invoke-RestMethod -Method Post -Uri "http://localhost:8001/requests" -Headers $headers -ContentType "application/json" -Body $body
$id = $request.correlation_id
$request | ConvertTo-Json -Depth 10
```

Poll until the request finishes (it may take a few minutes):

```powershell
do {
    Start-Sleep -Seconds 2
    $result = Invoke-RestMethod "http://localhost:8001/requests/$id" -Headers $headers
    Write-Host "Status: $($result.status)"
} while ($result.status -notin @("completed", "failed"))
$result | ConvertTo-Json -Depth 10
```

The answer is in `result.text`; a failed request has an `error`. For live SSE instead of polling, use `curl.exe` (Ctrl+C to stop):

```powershell
curl.exe -N -H "Authorization: Bearer $token" "http://localhost:8001/requests/$id/events"
```

Sending the same `Idempotency-Key` again for the same user and tenant returns the original request. Keys are currently unique per user across tenants; reuse in another tenant returns 409. The development token endpoint is for local testing only.

Useful places to look while it runs:

| What                                          | Where                                   |
| --------------------------------------------- | --------------------------------------- |
| API docs (try requests in the browser)        | http://localhost:8001/docs              |
| RabbitMQ queues (login `guest` / `guest`) | http://localhost:15672                  |
| Every event, as logged by the audit consumer  | `docker compose logs -f audit`        |
| Orchestrator decisions                        | `docker compose logs -f orchestrator` |
| Metrics                                       | http://localhost:8001/metrics           |

## 4. How a request flows

```
client -> gateway --(outbox)--> Kafka: request.received
                                   |
                              orchestrator --> RabbitMQ: agent.research --> research agent
                                   ^                                              |
                                   +------------- Kafka: task.completed ----------+
                              orchestrator --> RabbitMQ: agent.summarizer --> summarizer agent
                                   ^                                              |
                                   +------------- Kafka: task.completed ----------+
                              orchestrator marks the request completed (Postgres + Redis notifications -> SSE)
```

Postgres is the source of truth. SSE refreshes from Postgres after notifications and periodically, because Redis pub/sub can lose messages. The research agent calls a model; it does **not** search the web or verify sources.

## 5. Where things live

| Path                         | Purpose                                                                                         |
| ---------------------------- | ----------------------------------------------------------------------------------------------- |
| `app/gateway/`             | FastAPI: auth (JWT), rate limit, 429 admission control, idempotency, SSE                        |
| `app/orchestrator/main.py` | Consumes Kafka, decides next step, dispatches to RabbitMQ, owns request state                   |
| `app/agents/`              | `base.py` (shared logic), `research.py`, `summarizer.py`, `runner.py` (the worker loop) |
| `app/core/`                | Message formats, Kafka/RabbitMQ helpers, Postgres + outbox, guardrails, LLM client, telemetry   |
| `app/audit.py`             | Example extra Kafka consumer                                                                    |
| `sql/schema.sql`           | Database tables (including the outbox)                                                          |
| `deploy/`                  | KEDA autoscaling example for Kubernetes                                                         |

## 6. Things to experiment with

- **Scale an agent:** `docker compose up -d --scale agent-research=3`
- **Watch retries and the dead-letter queue:** put `MOCK_FAIL_RATE=0.5` in a `.env` file (copy `.env.example`), run `docker compose up -d`, send several requests, and look at `agent.research.retry` and `agent.research.dlq` in the RabbitMQ UI.
- **Use Anthropic instead:** set `LLM_PROVIDER=anthropic`, `ANTHROPIC_API_KEY`, and an Anthropic `LLM_MODEL`. OpenAI moderation still needs an OpenAI key if enabled.
- **Add an agent:** follow the comment at the top of `app/agents/registry.py`.
- **Stop everything:** `docker compose down` (add `-v` to also delete the database).

## 7. What is covered, and what is not

**Implemented in code**

- Kafka events and RabbitMQ work queues, with orchestrator-only routing and a `correlation_id` on everything
- Only the orchestrator and gateway touch Postgres; agents are stateless
- Outbox pattern, idempotency keys, dedupe of duplicate events
- JWT auth (dev secret or OIDC/JWKS), `user_id`/`tenant_id` in events and never the raw token
- Basic guardrails: prompt size limits, regex PII redaction and injection screening, optional OpenAI input moderation, untrusted-data wrapping, output checks, tool allowlist with approval list
- Budgets: max hops, max tokens, request deadline, per-task timeout
- Rate limiting and HTTP 429 admission control based on queue depth
- Retries with backoff, dead-letter queues, circuit breaker, fallback model, LLM concurrency limit
- SSE delivery using Redis pub/sub notifications and authoritative Postgres reads
- Prometheus metrics, OpenTelemetry spans with `correlation_id`, graceful agent shutdown
- Kafka in KRaft mode, `acks=all`, idempotent producer; quorum queues, prefetch, one queue per agent type

**Deployment work, not application code (nothing to write here, you configure it in your cloud)**

- Load balancer, API gateway (Kong/Envoy), CDN/WAF, TLS, multi-AZ, managed Kafka/RabbitMQ, secrets manager, CI/CD, infrastructure as code
- Kafka TLS/SASL/ACLs, RabbitMQ per-service users, mTLS (the local setup uses open ports and `guest`)
- Production settings: replication factor 3, `min.insync.replicas=2` (see `.env`/`config.py`), a real OIDC provider (`AUTH_MODE=oidc`)

**Not implemented yet (known gaps)**

- Large-payload storage in S3 (outputs are capped at 20,000 characters, so events stay small)
- Schema registry with Avro/Protobuf (events use a versioned JSON envelope instead)
- Consumer-lag-based admission control (it uses RabbitMQ queue depth) and sharding of a hot queue
- Per-user encryption of PII in events (PII is redacted before it enters the system)
- Ready-made Kubernetes manifests beyond the KEDA example, and real moderation/PII/injection tools (the regex guardrails are a starting point)
- Production-grade moderation, PII detection or prompt-injection protection; regexes are incomplete. HTTP request-size enforcement checks `Content-Length` only, so enforce a real body limit at a reverse proxy before deployment.
- Exactly-once execution: a retried task can call the model again and incur another charge.

## 8. Tests

After building the image, run focused offline tests without starting infrastructure or making API calls:

```powershell
docker compose run --rm --no-deps -v "$($PWD.Path)\tests:/app/tests:ro" gateway python -m unittest discover -s tests -v
```

## 9. Troubleshooting and shutdown

- **Port already in use** (8001, 5672, 15672, 29092): stop whatever uses it or change the left side of the port mapping in `docker-compose.yml`.
- **A service keeps restarting:** `docker compose logs <service>` shows why.
- **Requests stay `pending`:** check `docker compose logs orchestrator` and that `init` finished (`docker compose logs init`).
- **OpenAI errors:** verify the key, model access, billing and quota; inspect `docker compose logs agent-research agent-summarizer gateway`. Moderation failures reject requests rather than bypassing the check.
- **Kafka event repeatedly fails:** the orchestrator exits rather than discarding it; inspect `docker compose logs orchestrator` and fix the error. A poison event can block progress until corrected.
- **Stop without deleting data:** `docker compose down`.
- **Delete the database and start fresh:** `docker compose down -v` followed by `docker compose up --build -d`. This permanently removes the local Postgres volume.

This Compose setup is for local development, not production: it uses a development token endpoint and local broker credentials. Production needs a configured OIDC issuer, audience and JWKS URL, TLS, broker authorization, hardened secrets and independent security review.
