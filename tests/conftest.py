import asyncio
import hashlib
import hmac
import inspect
import json
import time
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace

import httpx
import pytest

from app.config import Settings
from app.llm import FlakyLLM
from app.main import create_app


def make_pdf(text):
    stream = f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET".encode()
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R "
        b"/Resources << /Font << /F1 5 0 R >> >> >>",
        b"<< /Length %d >>\nstream\n" % len(stream) + stream + b"\nendstream",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    out = bytearray(b"%PDF-1.4\n")
    offsets = []
    for number, body in enumerate(objects, 1):
        offsets.append(len(out))
        out += b"%d 0 obj\n" % number + body + b"\nendobj\n"
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
    for offset in offsets:
        out += b"%010d 00000 n \n" % offset
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objects) + 1, xref)
    return bytes(out)


def pdf_part(name: str, text: str):
    return ("files", (name, make_pdf(text), "application/pdf"))


class Sink:
    def __init__(self, secret: str, script=()):
        self.secret = secret
        self.script = deque(script)
        self.requests: list[dict] = []

    async def handle(self, request: httpx.Request) -> httpx.Response:
        body = request.content
        ts = request.headers["X-Webhook-Timestamp"]
        expected = hmac.new(self.secret.encode(), ts.encode() + b"." + body, hashlib.sha256).hexdigest()
        self.requests.append(
            {
                "id": request.headers["X-Webhook-Id"],
                "signature_ok": request.headers["X-Webhook-Signature"] == f"sha256={expected}",
                "event": json.loads(body),
            }
        )
        return httpx.Response(self.script.popleft() if self.script else 200)

    @property
    def events(self):
        return [r["event"] for r in self.requests]


class ScriptedLLM:
    def __init__(self, failures=(), delay: float = 0.0):
        self.failures = list(failures)
        self.delay = delay
        self.calls = 0
        self.billed = 0

    async def extract(self, text: str) -> dict:
        self.calls += 1
        await asyncio.sleep(self.delay)
        if self.failures:
            raise self.failures.pop(0)
        self.billed += 1
        return {"title": text[:20]}


def reliable_llm() -> FlakyLLM:
    return FlakyLLM(
        timeout_rate=0, rate_limit_rate=0, server_error_rate=0, timeout=0.2, latency=(0, 0), retry_after=(0.01, 0.02)
    )


async def until(check, timeout=30):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = check()
        if inspect.isawaitable(result):
            result = await result
        if result:
            return result
        await asyncio.sleep(0.02)
    raise AssertionError("timed out waiting for condition")


@pytest.fixture
def cfg(tmp_path):
    return Settings(
        db_path=str(tmp_path / "t.db"),
        blob_dir=str(tmp_path / "blobs"),
        poll_interval=0.01,
        backoff_base=0.01,
        backoff_cap=0.05,
        max_attempts=4,
        shutdown_grace=1.0,
    )


@pytest.fixture
def harness(cfg):
    @asynccontextmanager
    async def build(llm=None, sink_script=(), **overrides):
        settings = replace(cfg, **overrides)
        sink = Sink(settings.webhook_secret, sink_script)
        llm = llm or reliable_llm()
        app = create_app(settings, llm=llm, http=httpx.AsyncClient(transport=httpx.MockTransport(sink.handle)))
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                yield SimpleNamespace(client=client, app=app, llm=llm, sink=sink, db=app.state.db, cfg=settings)

    return build
