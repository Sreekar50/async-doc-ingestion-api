import asyncio
import random
import re

from .errors import LLMRateLimited, LLMServerError, LLMTimeout

_EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
_AMOUNT = re.compile(r"[$€£₹]\s?\d[\d,]*(?:\.\d+)?")
_DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b|\b\d{1,2}/\d{1,2}/\d{2,4}\b")


def _structure(text):
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    return {
        "title": lines[0][:120] if lines else "",
        "summary": " ".join(lines)[:240],
        "word_count": len(text.split()),
        "emails": sorted(set(_EMAIL.findall(text)))[:20],
        "amounts": sorted(set(_AMOUNT.findall(text)))[:20],
        "dates": sorted(set(_DATE.findall(text)))[:20],
        "model": "sim-llm-1",
    }


class FlakyLLM:
    def __init__(
        self,
        *,
        timeout_rate=0.10,
        rate_limit_rate=0.15,
        server_error_rate=0.15,
        timeout=10.0,
        latency=(0.05, 0.25),
        retry_after=(1.0, 3.0),
        seed=None,
    ):
        self.timeout_rate = timeout_rate
        self.rate_limit_rate = rate_limit_rate
        self.server_error_rate = server_error_rate
        self.timeout = timeout
        self.latency = latency
        self.retry_after = retry_after
        self.rng = random.Random(seed)
        self.calls = 0
        self.billed = 0

    @classmethod
    def from_settings(cls, cfg):
        return cls(
            timeout_rate=cfg.llm_timeout_rate,
            rate_limit_rate=cfg.llm_rate_limit_rate,
            server_error_rate=cfg.llm_server_error_rate,
            timeout=cfg.llm_timeout,
        )

    async def extract(self, text):
        self.calls += 1
        try:
            return await asyncio.wait_for(self._request(text), self.timeout)
        except asyncio.TimeoutError:
            raise LLMTimeout(f"no response within {self.timeout}s") from None

    async def _request(self, text):
        roll = self.rng.random()
        await asyncio.sleep(self.rng.uniform(*self.latency))
        if roll < self.timeout_rate:
            await asyncio.sleep(3600)
        roll -= self.timeout_rate
        if roll < self.rate_limit_rate:
            raise LLMRateLimited(self.rng.uniform(*self.retry_after))
        roll -= self.rate_limit_rate
        if roll < self.server_error_rate:
            raise LLMServerError(self.rng.choice((500, 502, 503)))
        self.billed += 1
        return _structure(text)
