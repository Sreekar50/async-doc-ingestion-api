import asyncio
import hashlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from urllib.parse import urlsplit

import httpx
from fastapi import APIRouter, Depends, FastAPI, File, Form, Header, HTTPException, Request, Response, UploadFile

from . import jobs
from .config import Settings
from .db import Database
from .llm import FlakyLLM
from .storage import BadUpload, BlobStore
from .worker import Processor

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

router = APIRouter()


def get_db(request: Request):
    return request.app.state.db


def _is_http_url(url):
    parts = urlsplit(url)
    return parts.scheme in ("http", "https") and bool(parts.hostname)


async def _create_batch(db, client_id, key, request_hash, webhook_url, uploads):
    now = time.time()
    async with db.tx() as conn:
        cur = await conn.execute(
            "SELECT id, request_hash FROM batches WHERE client_id = ? AND idempotency_key = ?", (client_id, key)
        )
        existing = await cur.fetchone()
        if existing:
            return existing["id"], existing["request_hash"], False

        batch_id = jobs.new_id()
        await conn.execute(
            "INSERT INTO batches (id, client_id, idempotency_key, request_hash, webhook_url, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (batch_id, client_id, key, request_hash, webhook_url, now),
        )
        for filename, sha, size in uploads:
            doc_id = jobs.new_id()
            await conn.execute(
                "INSERT INTO documents (id, batch_id, filename, sha256, size, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (doc_id, batch_id, filename, sha, size, now, now),
            )
            await jobs.enqueue(conn, "extract", doc_id)
        return batch_id, request_hash, True


async def _batch_view(db, batch_id):
    async with db.session() as conn:
        cur = await conn.execute("SELECT id, webhook_url, created_at FROM batches WHERE id = ?", (batch_id,))
        batch = await cur.fetchone()
        if batch is None:
            raise HTTPException(404, "batch not found")
        cur = await conn.execute(
            "SELECT id, filename, status, error FROM documents WHERE batch_id = ? ORDER BY rowid", (batch_id,)
        )
        docs = [dict(row) for row in await cur.fetchall()]
    statuses = {d["status"] for d in docs}
    if "pending" in statuses:
        status = "processing"
    else:
        status = "completed" if statuses == {"done"} else "completed_with_failures"
    return {
        "id": batch["id"],
        "status": status,
        "webhook_url": batch["webhook_url"],
        "created_at": batch["created_at"],
        "documents": docs,
    }


@router.post("/v1/batches", status_code=202)
async def create_batch(
    request: Request,
    response: Response,
    files: list[UploadFile] = File(...),
    webhook_url: str = Form(...),
    idempotency_key: str = Header(..., min_length=1, max_length=255),
    x_client_id: str = Header("default"),
    db=Depends(get_db),
):
    cfg = request.app.state.cfg
    blobs = request.app.state.blobs
    if not _is_http_url(webhook_url):
        raise HTTPException(422, "webhook_url must be an absolute http(s) URL")
    if len(files) > cfg.max_files_per_batch:
        raise HTTPException(413, f"at most {cfg.max_files_per_batch} files per batch")

    uploads = []
    for upload in files:
        try:
            sha, size = await blobs.ingest(upload, cfg.max_file_bytes)
        except BadUpload as exc:
            raise HTTPException(exc.status, f"{upload.filename}: {exc.detail}") from None
        uploads.append((os.path.basename(upload.filename or "document.pdf")[:255], sha, size))

    request_hash = hashlib.sha256(json.dumps([webhook_url, uploads]).encode()).hexdigest()
    batch_id, stored_hash, created = await _create_batch(
        db, x_client_id, idempotency_key, request_hash, webhook_url, uploads
    )
    if not created:
        if stored_hash != request_hash:
            raise HTTPException(422, "Idempotency-Key was already used with a different request")
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    response.headers["Location"] = f"/v1/batches/{batch_id}"
    return await _batch_view(db, batch_id)


@router.get("/v1/batches/{batch_id}")
async def get_batch(batch_id: str, db=Depends(get_db)):
    return await _batch_view(db, batch_id)


@router.get("/v1/documents/{document_id}")
async def get_document(document_id: str, db=Depends(get_db)):
    async with db.session() as conn:
        cur = await conn.execute(
            "SELECT d.id, d.batch_id, d.filename, d.status, d.result, d.error, "
            "j.attempts, j.run_at AS next_attempt_at, j.last_error, j.status AS job_status "
            "FROM documents d LEFT JOIN jobs j ON j.document_id = d.id AND j.kind = 'extract' "
            "WHERE d.id = ?",
            (document_id,),
        )
        row = await cur.fetchone()
    if row is None:
        raise HTTPException(404, "document not found")
    doc = dict(row)
    doc["result"] = json.loads(doc["result"]) if doc["result"] else None
    if doc.pop("job_status") != "queued" or not doc["attempts"]:
        doc["next_attempt_at"] = None
    return doc


@router.get("/v1/dead-letters")
async def list_dead_letters(limit: int = 100, db=Depends(get_db)):
    async with db.session() as conn:
        cur = await conn.execute(
            "SELECT j.id, j.kind, j.document_id, d.filename, j.attempts, j.last_error, j.updated_at AS died_at "
            "FROM jobs j JOIN documents d ON d.id = j.document_id "
            "WHERE j.status = 'dead' ORDER BY j.updated_at DESC LIMIT ?",
            (min(limit, 500),),
        )
        return [dict(row) for row in await cur.fetchall()]


@router.post("/v1/dead-letters/{job_id}/requeue", status_code=202)
async def requeue_dead_letter(job_id: str, db=Depends(get_db)):
    if not await jobs.requeue(db, job_id):
        raise HTTPException(404, "no dead-lettered job with that id")
    return {"id": job_id, "status": "queued"}


@router.get("/v1/stats")
async def stats(request: Request, db=Depends(get_db)):
    async with db.session() as conn:
        cur = await conn.execute("SELECT kind, status, COUNT(*) AS n FROM jobs GROUP BY kind, status")
        rows = await cur.fetchall()
    queue = {}
    for row in rows:
        queue.setdefault(row["kind"], {})[row["status"]] = row["n"]
    llm = request.app.state.llm
    return {"queue": queue, "llm": {"calls": llm.calls, "billed": llm.billed}}


@router.get("/healthz")
async def healthz():
    return {"ok": True}


@asynccontextmanager
async def lifespan(app: FastAPI):
    cfg = app.state.cfg
    db = Database(cfg.db_path)
    await db.open()
    app.state.db = db
    app.state.blobs = BlobStore(cfg.blob_dir)
    processor = Processor(db, cfg, app.state.llm, app.state.http, app.state.blobs)

    stop = asyncio.Event()
    pools = (("extract", cfg.extract_workers), ("webhook", cfg.webhook_workers))
    tasks = [asyncio.create_task(processor.run(kind, stop)) for kind, n in pools for _ in range(n)]
    try:
        yield
    finally:
        stop.set()
        _, pending = await asyncio.wait(tasks, timeout=cfg.shutdown_grace)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        await app.state.http.aclose()
        await db.close()


def create_app(cfg=None, llm=None, http=None):
    cfg = cfg or Settings.from_env()
    app = FastAPI(title="Resilient Document Ingestion", lifespan=lifespan)
    app.state.cfg = cfg
    app.state.llm = llm or FlakyLLM.from_settings(cfg)
    app.state.http = http or httpx.AsyncClient()
    app.include_router(router)
    return app


app = create_app()
