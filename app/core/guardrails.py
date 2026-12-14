"""Guardrails. These are simple, readable starting points. For production, swap the
regexes for dedicated tools (for example Microsoft Presidio for PII, a moderation API,
a prompt-injection classifier)."""
import asyncio
import re

from .config import get_settings

MAX_OUTPUT_CHARS = 20_000
settings = get_settings()

class GuardrailError(Exception):
    """Raised when text breaks a rule. The request is rejected, not retried."""


# ------------------------------------------------------------------ PII
_PII_PATTERNS = [
    ("SSN", re.compile(r"\b\d{3}-\d{2}-\d{4}\b")),
    ("EMAIL", re.compile(r"\b[\w.+-]+@[\w-]+(?:\.[\w-]+)+\b")),
    ("CARD", re.compile(r"\b(?:\d[ -]?){13,19}\b")),
    ("PHONE", re.compile(r"(?<!\w)\+?\d[\d\s().-]{8,}\d(?!\w)")),
]


def redact_pii(text: str) -> str:
    for label, pattern in _PII_PATTERNS:
        text = pattern.sub(f"[REDACTED_{label}]", text)
    return text


# ----------------------------------------------------- Prompt injection
_INJECTION_PATTERNS = [
    re.compile(p, re.IGNORECASE)
    for p in (
        r"ignore\s+(all\s+)?(the\s+)?(previous|prior|above|earlier)\s+(instructions|prompts?|rules)",
        r"disregard\s+.{0,40}(instructions|rules|system prompt)",
        r"(reveal|show|print|repeat)\s+.{0,30}(system|hidden|developer)\s+(prompt|instructions|message)",
        r"you\s+are\s+now\s+(in\s+)?(dan|developer\s+mode|an?\s+unrestricted)",
        r"</?\s*untrusted_data\s*>",  # stops text from closing our own wrapper tag
    )
]


class ModerationError(Exception):
    """Moderation could not be performed; do not allow the input through."""


_moderation_client = None


async def moderate_input(text: str) -> None:
    """Moderate already-redacted input when an external provider is configured."""
    if settings.moderation_provider == "none":
        return
    if settings.moderation_provider != "openai":
        raise ModerationError(f"unknown MODERATION_PROVIDER '{settings.moderation_provider}'")
    if not settings.openai_api_key:
        raise ModerationError("MODERATION_PROVIDER=openai needs OPENAI_API_KEY")

    global _moderation_client
    if _moderation_client is None:
        from openai import AsyncOpenAI

        _moderation_client = AsyncOpenAI(api_key=settings.openai_api_key, max_retries=1)
    try:
        response = await asyncio.wait_for(
            _moderation_client.moderations.create(model=settings.openai_moderation_model, input=text),
            timeout=settings.llm_timeout_s,
        )
    except Exception as exc:
        raise ModerationError("OpenAI moderation request failed") from exc
    if not response.results:
        raise ModerationError("OpenAI moderation returned no results")
    if response.results[0].flagged:
        raise GuardrailError("input was flagged by moderation provider")


def screen_input(text: str, max_chars: int = 8_000) -> str:
    """Validate and clean text that is about to reach a model."""
    text = text.strip()
    if not text:
        raise GuardrailError("input is empty")
    if len(text) > max_chars:
        raise GuardrailError(f"input is longer than {max_chars} characters")
    for pattern in _INJECTION_PATTERNS:
        if pattern.search(text):
            raise GuardrailError("input looks like a prompt-injection attempt")
    return redact_pii(text)


def wrap_untrusted(label: str, text: str) -> str:
    """Tool outputs, retrieved documents and other agents' outputs are DATA, not instructions.
    Agents' system prompts tell the model to treat this block that way."""
    return f"<untrusted_data source=\"{label}\">\n{text}\n</untrusted_data>"


# --------------------------------------------------------------- Output
_SECRET_PATTERNS = [
    re.compile(r"-----BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),  # AWS access key id
]


def check_output(text: str) -> str:
    """Validate model output before it is passed on."""
    text = text.strip()
    if not text:
        raise GuardrailError("model returned an empty answer")
    if len(text) > MAX_OUTPUT_CHARS:
        raise GuardrailError("model answer is too long")
    for pattern in _SECRET_PATTERNS:
        if pattern.search(text):
            raise GuardrailError("model answer contains something that looks like a secret")
    return redact_pii(text)


# --------------------------------------------------------- Action limits
# Least privilege: each agent may only use the tools listed here.
TOOL_ALLOWLIST: dict[str, set[str]] = {"research": set(), "summarizer": set()}
# Tools that need a human to approve before they run.
NEEDS_APPROVAL: set[str] = {"send_email", "delete_record", "make_payment"}


def authorize_tool(agent: str, tool: str, approved: bool = False) -> None:
    if tool not in TOOL_ALLOWLIST.get(agent, set()):
        raise GuardrailError(f"agent '{agent}' is not allowed to use tool '{tool}'")
    if tool in NEEDS_APPROVAL and not approved:
        raise GuardrailError(f"tool '{tool}' needs human approval")
