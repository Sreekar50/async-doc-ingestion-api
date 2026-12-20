import time
import uuid


class LostLease(Exception):
    pass


def new_id():
    return uuid.uuid4().hex


_READY = (
    "kind = :kind AND ("
    "(status = 'queued' AND run_at <= :now) OR "
    "(status = 'running' AND locked_until < :now))"
)


async def enqueue(conn, kind, document_id, payload=None, job_id=None):
    now = time.time()
    job_id = job_id or new_id()
    await conn.execute(
        "INSERT INTO jobs (id, kind, document_id, payload, run_at, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (job_id, kind, document_id, payload, now, now, now),
    )
    return job_id


async def claim(db, kind, lease):
    now = time.time()
    async with db.session() as conn:
        cur = await conn.execute(f"SELECT 1 FROM jobs WHERE {_READY} LIMIT 1", {"kind": kind, "now": now})
        if await cur.fetchone() is None:
            return None
    async with db.tx() as conn:
        cur = await conn.execute(
            f"""
            UPDATE jobs
               SET status = 'running', attempts = attempts + 1,
                   locked_until = :until, updated_at = :now
             WHERE id = (SELECT id FROM jobs WHERE {_READY} ORDER BY run_at LIMIT 1)
            RETURNING *
            """,
            {"kind": kind, "now": now, "until": now + lease},
        )
        rows = await cur.fetchall()
        return rows[0] if rows else None


async def finish(conn, job, status, run_at=None, error=None):
    cur = await conn.execute(
        "UPDATE jobs SET status = ?, run_at = COALESCE(?, run_at), locked_until = NULL, "
        "last_error = COALESCE(?, last_error), updated_at = ? "
        "WHERE id = ? AND status = 'running' AND attempts = ?",
        (status, run_at, error, time.time(), job["id"], job["attempts"]),
    )
    if cur.rowcount == 0:
        raise LostLease(job["id"])


async def requeue(db, job_id):
    now = time.time()
    async with db.tx() as conn:
        cur = await conn.execute(
            "UPDATE jobs SET status = 'queued', attempts = 0, run_at = ?, locked_until = NULL, updated_at = ? "
            "WHERE id = ? AND status = 'dead' RETURNING kind, document_id",
            (now, now, job_id),
        )
        rows = await cur.fetchall()
        if not rows:
            return False
        if rows[0]["kind"] == "extract":
            await conn.execute(
                "UPDATE documents SET status = 'pending', error = NULL, updated_at = ? WHERE id = ?",
                (now, rows[0]["document_id"]),
            )
        return True
