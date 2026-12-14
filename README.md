# Event-Driven Multi-Agent Architecture

An event-driven design that uses **Kafka for events** and **RabbitMQ for work**. Each system has a distinct responsibility: Kafka records what happened, while RabbitMQ delivers tasks to agents.

## Architecture

![Event-Driven Multi-Agent Architecture](./event_driven_multi_agent_architecture.png)

## The Role of Each Broker

| Broker             | Carries                                                                      | Why it fits                                                                                               |
| ------------------ | ---------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| **Kafka**    | Events such as `request received`, `task completed`, and `task failed` | Its durable log can be subscribed to and replayed, supporting orchestration, auditing, and observability. |
| **RabbitMQ** | Commands such as `Agent X, do this task`                                   | Work queues route each task to one worker and support acknowledgements, retries, and dead-letter queues.  |

## Typical Flow

1. A task is submitted and a `request received` event is recorded in Kafka.
2. RabbitMQ delivers the task to an agent through its work queue.
3. The agent processes the task and acknowledges it; failed work can be retried or sent to a dead-letter queue.
4. The outcome—`task completed` or `task failed`—is recorded in Kafka for subscribers.

## Visual Architecture

<video src="./event_driven_multi_agent_architecture_cinematic%20(1).mp4" controls width="100%"></video>

[Open the architecture video](<./event_driven_multi_agent_architecture_cinematic%20(1).mp4>)

## The Architectre WorkFlow:

1. The API receives a request and publishes request.recieved to kafka with a correlation_id
2. The Orchestrator consumes it,decides which agent(s) should handle it and puts task messages on that agent's RabbitMQ queue (agent.research,agent.summarizer, and so on)
3. The agent does the work, then publishes task.completed or task.failed to Kafka.
4. The Orchestrator consumes the result and either dispatches the next step or publishes the next request.

**Agents never call each other directly. Everything goes through the orchestrator, which keeps the system debuggable**

## Facts:

1. **Kafka has two kind of producers** The gateway and the agents both write to it, and the orchestrator is the only consumer that makes the deciions. Any extra consumers (logging, metrics, audit) can subscribe to the same topics without touching the core flow.
2. **RabbitMQ** only ever carries "do this task" messages.Nothing flows back through it, which keeps the two broker's jobs cleanly separated
3. **Only the orchestrator and gateway touch the state store** Agents stay stateless so we can run several copies of any agent for scaling.
4. **The gateway reads state and the orchester writes it**. That keeps the status of a request consistent, with the orchestrator as the one source of truth after the initial pending write.

## Bottleneck for Scaling

**For an LLM-agent system,the brokers are rarely the limit. The limits are LLm provider rate limits, per-request latency(seconds not milliseconds) and cost.Millions of registered users is different from millions of concurrent ones, So do the capacity math early:
peak requests per second X average LLM calls per request X average latency will tell how many worker we need.**

## Bottleneck Control Plan

### Edge and Traffic

- **Load balancer:** We put an L7 balancer (such as ALB, Nginx, or Envoy) in front of multiple identical FastAPI replicas. Keep the gateway stateless so any replica can handle any request.
- **API gateway:** Used Kong, Traefik, Envoy, or a cloud-managed gateway for TLS termination, routing, request-size limits, per-user rate limiting, and token validation. The gateway and load balancer may be combined.
- **CDN/WAF:** Place a CDN and web application firewall in front of the service for DDoS and bot protection.
- **Admission control:** We monitor queue depth or consumer lag. If either exceeds its configured threshold, return **HTTP 429 (Too Many Requests)** rather than accepting work the system cannot process promptly.

### Authentication and Authorization

- **Use OAuth 2.0/ OIDC with an identity provider** (keycloak,AuthO,Cognito, Entra ID)  issues the tokens
- **JWTs are access tokens**, The Gateway or FastAPI validates the signature against the provider's JWKS endpoint. Useing short expiry plus refresh tokens and put scopes and roles in the claims.
- **Put user_id and tenant_id in your event envelope, but never the raw token**. Agents should authorize on those fields.
- **Secure the brokers too**. Kafka needs TLS, SASL and ACLs per topic. RabbitMQ needs per-service users and vhost permissions. Service-to-service traffic can use mTLS.

### Guardrails (for the agent layer)

- **Input**: Size limits, PII redaction, moderation, and prompt injection screening. Treating tool outputs and retrieved documents as untrusted input too, since indirect injection comes from there.
- **Output**: Validate against a schema, filter for PII or policy violations, and check before anything reaches the user or triggers an action.
- **Action limits**: Give each agent least-privilege tool access with allowlists, and require human approval for risky actions.
  Budget limits. Max hops (we already have hop_count), max tokens, max cost and a timeout per request, so a runaway agent loop can’t burn money.

### Scaling the brokers

- **Kafka**: Parallelism is capped by partition count, so plan partitions for your peak consumer count. Use replication factor 3, acks=all and min.insync.replicas=2 for durability. A schema registry (Avro or Protobuf) lets event formats evolve safely.
- **RabbitMQ** : Use quorum queues in a cluster, set prefetch_count per worker, and use one queue per agent type. For very high volume, shard a hot queue.
- **Payloads** : Keep Large Payloads(documents, long Contexts) in object storage like S3 and put only a reference in the event.

### Data layer

- A managed Postgres with replicas for durable state, and Redis for caching and fast status reads.
- The outbox pattern, so the state write and event publish can’t drift apart.
- Idempotency keys on POST /requests, so client retries should not create duplicates.

### Delivering results at scale

Polling gets expensive with a lot of users. Moving to SSE or WebSockets, backed by Redis pub/sub or a small notification service, so any API replica can push to a client connected to a different replica.

### Reliability and observability

- Retries with backoff, dead-letter queues, and circuit breakers and timeouts around LLM provider calls, plus a fallback model or provider.
- OpenTelemetry tracing with correlation_id on every span, and metrics on consumer lag, queue depth, p95 latency, error rate, token usage and cost. Alert on lag and DLQ growth.
- Multi-AZ deployment and graceful shutdown, so workers finish or requeue in-flight tasks.

### Deployment and operations

1. Kubernetes with autoscaling driven by queue depth and consumer lag (KEDA does this well), not CPU.
2. Managed Kafka (Confluent Cloud, MSK) and managed RabbitMQ (CloudAMQP, Amazon MQ) this saves a lot of operational pain.
3. Secrets in a secrets manager, infrastructure as code, and CI/CD.
4. Compliance: Kafka’s immutable log is great for audit but awkward for deletion requests, so plan for PII early (encrypt per user, or keep PII out of events).

### Stack For Low Latency

- **API**: FastAPI + uvicorn[standard] (uses uvloop)
- **Serialization**: Pydantic V2 + orjson
- **RabbitMQ**: aio-pika
- **Kafka**: aiokafka, confluent-kafka
- **State and Cache**: asyncpg for Postgres, redis.asyncio for Redis
- **Local Infra**: Docker Compose with Kafka in KRaft mode (no Zookeeper), RabbitMQ with the management UI, Postgres and Redis
