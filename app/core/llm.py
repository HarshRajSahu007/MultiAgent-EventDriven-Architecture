"""LLM access with the protections the README asks for: a limit on simultaneous calls
(provider rate limits), a timeout, a circuit breaker, and a fallback model."""
import asyncio
import logging
import random
import time
from dataclasses import dataclass

from .config import get_settings

log = logging.getLogger(__name__)
settings = get_settings()


class LLMError(Exception):
    pass


@dataclass
class LLMResult:
    text: str
    input_tokens: int = 0
    output_tokens: int = 0


class MockProvider:
    """Fake model so you can run everything without an API key or any cost."""

    async def complete(self, model: str, system: str, user: str, max_tokens: int) -> LLMResult:
        await asyncio.sleep(0.3)
        if random.random() < settings.mock_fail_rate:
            raise RuntimeError("mock LLM failure (MOCK_FAIL_RATE)")
        snippet = " ".join(user.split())[:300]
        text = f"[mock answer from {model}] Based on what I was given: {snippet}"
        return LLMResult(text=text, input_tokens=len(user) // 4, output_tokens=len(text) // 4)


class AnthropicProvider:
    def __init__(self) -> None:
        if not settings.anthropic_api_key:
            raise RuntimeError("LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY")
        from anthropic import AsyncAnthropic

        self._client = AsyncAnthropic(api_key=settings.anthropic_api_key, max_retries=1)

    async def complete(self, model: str, system: str, user: str, max_tokens: int) -> LLMResult:
        resp = await self._client.messages.create(
            model=model,
            max_tokens=max_tokens,
            system=system,
            messages=[{"role": "user", "content": user}],
        )
        text = "".join(block.text for block in resp.content if block.type == "text")
        return LLMResult(text=text, input_tokens=resp.usage.input_tokens, output_tokens=resp.usage.output_tokens)


class OpenAIProvider:
    def __init__(self) -> None:
        if not settings.openai_api_key:
            raise RuntimeError("LLM_PROVIDER=openai needs OPENAI_API_KEY")
        from openai import AsyncOpenAI

        self._client = AsyncOpenAI(api_key=settings.openai_api_key, max_retries=1)

    async def complete(self, model: str, system: str, user: str, max_tokens: int) -> LLMResult:
        resp = await self._client.chat.completions.create(
            model=model,
            max_completion_tokens=max_tokens,
            messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
        )
        if not resp.choices:
            raise LLMError("OpenAI returned no choices")
        text = resp.choices[0].message.content or ""
        if resp.usage is None:
            raise LLMError("OpenAI returned no token usage")
        return LLMResult(text=text, input_tokens=resp.usage.prompt_tokens, output_tokens=resp.usage.completion_tokens)


class CircuitBreaker:
    """After N failures in a row, stop calling the model for a while instead of
    piling more requests onto a provider that is down."""

    def __init__(self, threshold: int, reset_s: float) -> None:
        self.threshold = threshold
        self.reset_s = reset_s
        self.failures = 0
        self.opened_at: float | None = None
        self.half_open = False

    def allow(self) -> bool:
        if self.opened_at is None:
            return True
        if self.half_open or time.monotonic() - self.opened_at < self.reset_s:
            return False
        self.half_open = True
        return True

    def record_success(self) -> None:
        self.failures = 0
        self.opened_at = None
        self.half_open = False

    def record_failure(self) -> None:
        self.failures += 1
        if self.failures >= self.threshold:
            self.opened_at = time.monotonic()
            self.half_open = False


class LLMClient:
    def __init__(self) -> None:
        if settings.llm_provider == "anthropic":
            self._provider = AnthropicProvider()
        elif settings.llm_provider == "openai":
            self._provider = OpenAIProvider()
        elif settings.llm_provider == "mock":
            self._provider = MockProvider()
        else:
            raise RuntimeError(f"unknown LLM_PROVIDER '{settings.llm_provider}'")
        self._models = [settings.llm_model]
        if settings.llm_fallback_model and settings.llm_fallback_model != settings.llm_model:
            self._models.append(settings.llm_fallback_model)
        self._breakers = {m: CircuitBreaker(settings.breaker_failures, settings.breaker_reset_s) for m in self._models}
        self._slots = asyncio.Semaphore(settings.llm_concurrency)

    async def complete(self, system: str, user: str, max_tokens: int) -> LLMResult:
        last_error: Exception | None = None
        async with self._slots:
            for model in self._models:
                breaker = self._breakers[model]
                if not breaker.allow():
                    continue
                try:
                    result = await asyncio.wait_for(
                        self._provider.complete(model, system, user, max_tokens),
                        timeout=settings.llm_timeout_s,
                    )
                except asyncio.CancelledError:
                    breaker.record_failure()
                    raise
                except Exception as exc:
                    breaker.record_failure()
                    last_error = exc
                    log.warning("LLM call failed on %s: %r", model, exc)
                    continue
                breaker.record_success()
                return result
        raise LLMError(f"no model available (last error: {last_error!r})")
