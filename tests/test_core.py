import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi import HTTPException, Response

from app.core import bus, guardrails, llm
from app.core.db import load_state
from app.gateway import main as gateway
from app.gateway import auth
from app.gateway.auth import Principal


class OpenAITests(unittest.IsolatedAsyncioTestCase):
    async def test_openai_completion_and_usage(self):
        response = SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content="answer"))],
            usage=SimpleNamespace(prompt_tokens=7, completion_tokens=3),
        )
        client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=AsyncMock(return_value=response))))
        with patch.object(llm.settings, "openai_api_key", "test-key"), patch("openai.AsyncOpenAI", return_value=client):
            provider = llm.OpenAIProvider()
            result = await provider.complete("model", "system", "question", 20)
        self.assertEqual((result.text, result.input_tokens, result.output_tokens), ("answer", 7, 3))
        client.chat.completions.create.assert_awaited_once_with(
            model="model",
            max_completion_tokens=20,
            messages=[{"role": "system", "content": "system"}, {"role": "user", "content": "question"}],
        )

    async def test_moderation_rejects_flagged_and_fails_closed(self):
        create = AsyncMock(return_value=SimpleNamespace(results=[SimpleNamespace(flagged=True)]))
        client = SimpleNamespace(moderations=SimpleNamespace(create=create))
        with patch.object(guardrails.settings, "moderation_provider", "openai"), \
             patch.object(guardrails.settings, "openai_api_key", "test-key"), \
             patch.object(guardrails, "_moderation_client", client):
            with self.assertRaises(guardrails.GuardrailError):
                await guardrails.moderate_input("text")
            create.side_effect = RuntimeError("provider unavailable")
            with self.assertRaises(guardrails.ModerationError):
                await guardrails.moderate_input("text")
            create.side_effect = None
            create.return_value = SimpleNamespace(results=[])
            with self.assertRaises(guardrails.ModerationError):
                await guardrails.moderate_input("text")

    async def test_mock_moderation_needs_no_key(self):
        with patch.object(guardrails.settings, "moderation_provider", "none"), \
             patch.object(guardrails.settings, "openai_api_key", ""):
            await guardrails.moderate_input("text")


class ReliabilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_oidc_requires_issuer_and_audience(self):
        with patch.object(auth.settings, "auth_mode", "oidc"), \
             patch.object(auth.settings, "oidc_jwks_url", "https://example.test/keys"), \
             patch.object(auth.settings, "oidc_issuer", ""), \
             patch.object(auth.settings, "oidc_audience", ""):
            with self.assertRaises(RuntimeError):
                auth.validate_auth_configuration()

    async def test_circuit_breaker_allows_only_one_trial(self):
        breaker = llm.CircuitBreaker(threshold=1, reset_s=0)
        breaker.record_failure()
        self.assertTrue(breaker.allow())
        self.assertFalse(breaker.allow())
        breaker.record_success()
        self.assertTrue(breaker.allow())

    async def test_failed_kafka_handler_is_not_dropped(self):
        handler = AsyncMock(side_effect=RuntimeError("unavailable"))
        with patch.object(bus.asyncio, "sleep", new_callable=AsyncMock):
            with self.assertRaisesRegex(RuntimeError, "unavailable"):
                await bus._handle_with_retries(handler, "topic", {})
        self.assertEqual(handler.await_count, 3)

    async def test_state_is_read_from_postgres(self):
        pool = SimpleNamespace(fetchrow=AsyncMock(return_value=None))
        self.assertIsNone(await load_state(pool, "request-id"))
        pool.fetchrow.assert_awaited_once()

    async def test_cross_tenant_idempotency_key_does_not_expose_state(self):
        conn = MagicMock()
        conn.fetchrow = AsyncMock(return_value=None)
        conn.transaction.return_value.__aenter__ = AsyncMock()
        conn.transaction.return_value.__aexit__ = AsyncMock(return_value=False)
        pool = MagicMock()
        pool.acquire.return_value.__aenter__ = AsyncMock(return_value=conn)
        pool.acquire.return_value.__aexit__ = AsyncMock(return_value=False)
        pool.fetchrow = AsyncMock(return_value={"tenant_id": "other-tenant"})
        app_state = SimpleNamespace(pool=pool, redis=object())
        request = SimpleNamespace(app=SimpleNamespace(state=app_state))
        with patch.object(gateway, "enforce_rate_limit", new_callable=AsyncMock), \
             patch.object(gateway, "admission_control", new_callable=AsyncMock), \
             patch.object(gateway, "moderate_input", new_callable=AsyncMock):
            with self.assertRaises(HTTPException) as raised:
                await gateway.create_request(
                    gateway.CreateRequest(prompt="hello"), request, Response(),
                    Principal("alice", "tenant", {"agents:invoke"}), "same-key",
                )
        self.assertEqual(raised.exception.status_code, 409)


if __name__ == "__main__":
    unittest.main()
