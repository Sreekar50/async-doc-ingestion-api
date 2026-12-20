import asyncio
import hashlib
import hmac
import json
from collections import Counter

from fastapi import FastAPI, Request, Response

SECRET = b"dev-secret"
attempts = Counter()
state = {"down": True}
app = FastAPI()


async def receive(request):
    body = await request.body()
    event = json.loads(body)
    ts = request.headers["X-Webhook-Timestamp"]
    expected = hmac.new(SECRET, ts.encode() + b"." + body, hashlib.sha256).hexdigest()
    valid = request.headers["X-Webhook-Signature"] == "sha256=" + expected
    event_id = request.headers["X-Webhook-Id"]
    attempts[event_id] += 1
    n = attempts[event_id]
    label = (
        f"{request.url.path:8} event={event_id[:8]} attempt={n} "
        f"{event['type']:18} {event['data']['filename']:12} signature_ok={valid}"
    )
    return n, label


def respond(label, status, headers=None):
    print(f"{label} -> {status}", flush=True)
    return Response(status_code=status, headers=headers)


@app.post("/ok")
@app.post("/hook")
async def ok(request: Request):
    n, label = await receive(request)
    return respond(label, 200)


@app.post("/flaky")
async def flaky(request: Request):
    n, label = await receive(request)
    if n == 1:
        return respond(label, 500)
    if n == 2:
        return respond(label, 429, {"Retry-After": "2"})
    return respond(label, 200)


@app.post("/reject")
async def reject(request: Request):
    n, label = await receive(request)
    return respond(label, 400)


@app.post("/slow")
async def slow(request: Request):
    n, label = await receive(request)
    print(f"{label} -> sleeping 5s", flush=True)
    await asyncio.sleep(5)
    return Response(status_code=200)


@app.post("/outage")
async def outage(request: Request):
    n, label = await receive(request)
    return respond(label, 503 if state["down"] else 200)


@app.post("/control/{mode}")
async def control(mode: str):
    state["down"] = mode == "down"
    return {"down": state["down"]}
