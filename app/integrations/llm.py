"""LLM provider abstraction. Credentials and model come from settings (ANTHROPIC_API_KEY / CLAUDE_MODEL);
nothing is hardcoded. Add another provider by implementing `LLMClient`."""
import json
import logging
import re
from typing import Protocol

from app.core.config import Settings
from app.core.logging import log

logger = logging.getLogger(__name__)


class LLMError(Exception):
    code = "llm_error"


class LLMNotConfigured(LLMError):
    code = "llm_not_configured"


class LLMInvalidResponse(LLMError):
    code = "llm_invalid_response"


class LLMClient(Protocol):
    name: str
    model: str

    async def complete_json(self, system: str, user: str, max_tokens: int | None = None) -> dict: ...


def parse_json_object(text: str) -> dict:
    """The model is asked for bare JSON but may wrap it in prose or a code fence."""
    text = (text or "").strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.I)
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end <= start:
        raise LLMInvalidResponse("response contains no JSON object")
    try:
        data = json.loads(text[start:end + 1])
    except ValueError as e:
        raise LLMInvalidResponse(f"response is not valid JSON: {e}") from e
    if not isinstance(data, dict):
        raise LLMInvalidResponse("response JSON is not an object")
    return data


class AnthropicLLM:
    name = "anthropic"

    def __init__(self, settings: Settings, client=None):
        key = settings.anthropic_api_key
        if client is None and not (key and key.get_secret_value()):
            raise LLMNotConfigured("ANTHROPIC_API_KEY is not set")
        self.model = settings.claude_model
        self.max_tokens = settings.llm_max_tokens
        if client is None:
            import anthropic

            client = anthropic.AsyncAnthropic(api_key=key.get_secret_value(), timeout=settings.llm_timeout_seconds, max_retries=2)
        self._client = client

    async def complete_json(self, system: str, user: str, max_tokens: int | None = None) -> dict:
        import anthropic

        try:
            msg = await self._client.messages.create(
                model=self.model, max_tokens=max_tokens or self.max_tokens, system=system,
                messages=[{"role": "user", "content": user}])
        except anthropic.AuthenticationError as e:
            raise LLMError("LLM authentication failed") from e
        except anthropic.APIError as e:  # rate limit, connection, timeout, 5xx (the SDK already retried)
            raise LLMError(f"LLM request failed: {type(e).__name__}") from e
        if getattr(msg, "stop_reason", None) == "max_tokens":
            raise LLMInvalidResponse("answer was cut off at the token limit")
        text = "".join(getattr(b, "text", "") for b in msg.content)
        log(logger, "llm_call", model=self.model, input_tokens=getattr(msg.usage, "input_tokens", None),
            output_tokens=getattr(msg.usage, "output_tokens", None))
        return parse_json_object(text)


def build_llm(settings: Settings) -> LLMClient | None:
    """None when no provider is configured: callers then use the rule-based fallback."""
    if settings.llm_provider.lower() == "anthropic":
        try:
            return AnthropicLLM(settings)
        except LLMNotConfigured:
            return None
    return None
