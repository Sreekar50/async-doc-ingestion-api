import asyncio
import contextlib
from pathlib import Path

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    id              TEXT PRIMARY KEY,
    client_id       TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    webhook_url     TEXT NOT NULL,
    created_at      REAL NOT NULL,
    UNIQUE (client_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS documents (
    id         TEXT PRIMARY KEY,
    batch_id   TEXT NOT NULL REFERENCES batches(id),
    filename   TEXT NOT NULL,
    sha256     TEXT NOT NULL,
    size       INTEGER NOT NULL,
    status     TEXT NOT NULL DEFAULT 'pending',
    result     TEXT,
    error      TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_documents_batch ON documents(batch_id);

CREATE TABLE IF NOT EXISTS extractions (
    sha256     TEXT PRIMARY KEY,
    result     TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    id           TEXT PRIMARY KEY,
    kind         TEXT NOT NULL,
    document_id  TEXT NOT NULL REFERENCES documents(id),
    payload      TEXT,
    status       TEXT NOT NULL DEFAULT 'queued',
    attempts     INTEGER NOT NULL DEFAULT 0,
    run_at       REAL NOT NULL,
    locked_until REAL,
    last_error   TEXT,
    created_at   REAL NOT NULL,
    updated_at   REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_ready ON jobs(kind, status, run_at);
CREATE INDEX IF NOT EXISTS idx_jobs_document ON jobs(document_id);
"""

PRAGMAS = ("journal_mode=WAL", "synchronous=NORMAL", "busy_timeout=30000", "foreign_keys=ON")


class Database:
    def __init__(self, path, pool_size=10):
        self.path = path
        self.pool_size = pool_size
        self._pool = asyncio.Queue()
        self._conns = []
        self._write_lock = asyncio.Lock()

    async def open(self):
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        for _ in range(self.pool_size):
            conn = await aiosqlite.connect(self.path, isolation_level=None)
            conn.row_factory = aiosqlite.Row
            for pragma in PRAGMAS:
                await conn.execute(f"PRAGMA {pragma}")
            self._conns.append(conn)
            self._pool.put_nowait(conn)
        await self._conns[0].executescript(SCHEMA)

    async def close(self):
        for conn in self._conns:
            await conn.close()

    @contextlib.asynccontextmanager
    async def session(self):
        conn = await self._pool.get()
        try:
            yield conn
        finally:
            self._pool.put_nowait(conn)

    @contextlib.asynccontextmanager
    async def tx(self):
        async with self._write_lock, self.session() as conn:
            await conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                await conn.execute("ROLLBACK")
                raise
            await conn.execute("COMMIT")
