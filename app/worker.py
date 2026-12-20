import asyncio
import hashlib
import hmac
import json
import logging
import random
import time
import weakref

import httpx

from . import jobs, pdf
from .errors import LLMRateLimited, PermanentError, RetryableError
from .jobs import LostLease

log = logging.getLogger("ingest.worker")


def backoff(attempt, base, cap, retry_after=None):
    top = min(cap, base * 2 ** (attempt - 1))
    delay = top / 2 + random.uniform(0, top / 2)
    return max(delay, retry_after or 0)


def retry_after_header(resp):
    try:
        return float(resp.headers["Retry-After"])
    except (KeyError, ValueError):
        return None


class Cooldown:
    def __init__(self):
        self.until = 0.0

    def trip(self, seconds):
        self.until = max(self.until, time.monotonic() + seconds)

    async def wait(self):
        while self.until > time.monotonic():
            await asyncio.sleep(self.until - time.monotonic())


class Processor:
    def __init__(self, db, cfg, llm, http, blobs):
        self.db = db
        self.cfg = cfg
        self.llm = llm
        self.http = http
        self.blobs = blobs
        self.cooldown = Cooldown()
        self.locks = weakref.WeakValueDictionary()
        self.handlers = {"extract": self.extract, "webhook": self.deliver}

    async def run(self, kind, stop):
        handler = self.handlers[kind]
        while not stop.is_set():
            try:
                if kind == "extract":
                    await self.cooldown.wait()
                job = await jobs.claim(self.db, kind, self.cfg.lease_seconds)
                if job is None:
                    try:
                        await asyncio.wait_for(stop.wait(), self.cfg.poll_interval)
                    except asyncio.TimeoutError:
                        pass
                    continue
                await self.execute(job, handler)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("%s worker loop failed", kind)
                await asyncio.sleep(1)

    async def execute(self, job, handler):
        try:
            if job["attempts"] > self.cfg.max_attempts:
                raise PermanentError("lease expired too many times, worker probably crashes on this job")
            await handler(job)
        except LostLease:
            log.warning("job %s lost its lease, dropping result", job["id"])
        except Exception as exc:
            await self.handle_failure(job, exc)

    async def handle_failure(self, job, exc):
        error = f"{type(exc).__name__}: {exc}"
        if not isinstance(exc, (RetryableError, PermanentError)):
            log.exception("unexpected error in job %s", job["id"], exc_info=exc)

        give_up = isinstance(exc, PermanentError) or job["attempts"] >= self.cfg.max_attempts
        try:
            async with self.db.tx() as conn:
                if give_up:
                    await self.bury(conn, job, error)
                else:
                    delay = backoff(
                        job["attempts"],
                        self.cfg.backoff_base,
                        self.cfg.backoff_cap,
                        getattr(exc, "retry_after", None),
                    )
                    await jobs.finish(conn, job, "queued", run_at=time.time() + delay, error=error)
                    log.warning("job %s attempt %d failed (%s), retrying in %.2fs", job["id"], job["attempts"], error, delay)
        except LostLease:
            log.warning("job %s lost its lease while failing", job["id"])

    async def bury(self, conn, job, error):
        await jobs.finish(conn, job, "dead", error=error)
        log.error("job %s dead after %d attempt(s): %s", job["id"], job["attempts"], error)
        if job["kind"] != "extract":
            return
        await conn.execute(
            "UPDATE documents SET status = 'failed', error = ?, updated_at = ? WHERE id = ?",
            (error, time.time(), job["document_id"]),
        )
        await self.emit(conn, job["document_id"], "document.failed")

    async def cached(self, sha):
        async with self.db.session() as conn:
            cur = await conn.execute("SELECT result FROM extractions WHERE sha256 = ?", (sha,))
            row = await cur.fetchone()
        return row["result"] if row else None

    async def extract(self, job):
        async with self.db.session() as conn:
            cur = await conn.execute("SELECT id, sha256 FROM documents WHERE id = ?", (job["document_id"],))
            doc = await cur.fetchone()
        sha = doc["sha256"]

        lock = self.locks.get(sha) or self.locks.setdefault(sha, asyncio.Lock())
        async with lock:
            result = await self.cached(sha)
            if result is None:
                text = await asyncio.to_thread(pdf.extract_text, self.blobs.path(sha))
                try:
                    result = json.dumps(await self.llm.extract(text))
                except LLMRateLimited as exc:
                    self.cooldown.trip(min(exc.retry_after, self.cfg.backoff_cap))
                    raise
                async with self.db.tx() as conn:
                    await conn.execute(
                        "INSERT OR IGNORE INTO extractions (sha256, result, created_at) VALUES (?, ?, ?)",
                        (sha, result, time.time()),
                    )

        async with self.db.tx() as conn:
            await jobs.finish(conn, job, "done")
            await conn.execute(
                "UPDATE documents SET status = 'done', result = ?, error = NULL, updated_at = ? WHERE id = ?",
                (result, time.time(), doc["id"]),
            )
            await self.emit(conn, doc["id"], "document.processed")

    async def emit(self, conn, document_id, event_type):
        cur = await conn.execute(
            "SELECT d.batch_id, d.filename, d.status, d.result, d.error, b.webhook_url "
            "FROM documents d JOIN batches b ON b.id = d.batch_id WHERE d.id = ?",
            (document_id,),
        )
        doc = await cur.fetchone()
        data = {
            "batch_id": doc["batch_id"],
            "document_id": document_id,
            "filename": doc["filename"],
            "status": doc["status"],
        }
        if doc["status"] == "done":
            data["result"] = json.loads(doc["result"])
        else:
            data["error"] = doc["error"]

        event_id = jobs.new_id()
        event = {"id": event_id, "type": event_type, "created_at": time.time(), "data": data}
        payload = json.dumps({"url": doc["webhook_url"], "event": event})
        await jobs.enqueue(conn, "webhook", document_id, payload, job_id=event_id)

    async def deliver(self, job):
        payload = json.loads(job["payload"])
        body = json.dumps(payload["event"], separators=(",", ":")).encode()
        ts = str(int(time.time()))
        sig = hmac.new(self.cfg.webhook_secret.encode(), ts.encode() + b"." + body, hashlib.sha256).hexdigest()
        headers = {
            "Content-Type": "application/json",
            "X-Webhook-Id": job["id"],
            "X-Webhook-Timestamp": ts,
            "X-Webhook-Signature": "sha256=" + sig,
        }
        try:
            resp = await self.http.post(payload["url"], content=body, headers=headers, timeout=self.cfg.webhook_timeout)
        except httpx.HTTPError as exc:
            raise RetryableError(f"{type(exc).__name__}: {exc}") from exc

        if resp.is_success:
            async with self.db.tx() as conn:
                await jobs.finish(conn, job, "done")
        elif resp.status_code in (408, 429) or resp.status_code >= 500:
            raise RetryableError(f"receiver returned {resp.status_code}", retry_after_header(resp))
        else:
            raise PermanentError(f"receiver rejected webhook with {resp.status_code}")
