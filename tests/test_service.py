import asyncio

import pytest

from app import jobs
from app.db import Database
from app.errors import LLMRateLimited, LLMServerError, LLMTimeout
from app.jobs import LostLease
from app.llm import FlakyLLM
from app.worker import backoff
from conftest import ScriptedLLM, pdf_part, until

HOOK = {"webhook_url": "http://hooks.test/in"}


def upload(h, files, key="k1", data=HOOK, **headers):
    return h.client.post("/v1/batches", files=files, data=data, headers={"Idempotency-Key": key, **headers})


async def settled(h, batch_id):
    async def check():
        body = (await h.client.get(f"/v1/batches/{batch_id}")).json()
        return body if body["status"] != "processing" else None

    return await until(check)


async def dead_letters(h):
    return (await h.client.get("/v1/dead-letters")).json()


async def test_retry_with_same_key_is_replayed(harness):
    async with harness() as h:
        files = [pdf_part("a.pdf", "alpha"), pdf_part("b.pdf", "beta")]
        first = await upload(h, files)
        second = await upload(h, files)

        assert first.status_code == 202
        assert second.status_code == 200
        assert second.headers["Idempotent-Replayed"] == "true"
        assert first.json()["id"] == second.json()["id"]

        await settled(h, first.json()["id"])
        await until(lambda: len(h.sink.requests) == 2)
        stats = (await h.client.get("/v1/stats")).json()
        assert stats["queue"]["extract"] == {"done": 2}
        assert h.llm.billed == 2


async def test_same_key_different_body_rejected(harness):
    async with harness() as h:
        assert (await upload(h, [pdf_part("a.pdf", "alpha")])).status_code == 202
        assert (await upload(h, [pdf_part("a.pdf", "other")])).status_code == 422


async def test_keys_are_per_client(harness):
    async with harness() as h:
        files = [pdf_part("a.pdf", "alpha")]
        a = await upload(h, files, **{"X-Client-Id": "acme"})
        b = await upload(h, files, **{"X-Client-Id": "globex"})
        assert a.status_code == b.status_code == 202
        assert a.json()["id"] != b.json()["id"]


async def test_concurrent_duplicates_make_one_batch(harness):
    async with harness() as h:
        files = [pdf_part("a.pdf", "alpha")]
        responses = await asyncio.gather(*(upload(h, files) for _ in range(8)))
        assert sorted(r.status_code for r in responses) == [200] * 7 + [202]
        assert len({r.json()["id"] for r in responses}) == 1
        await settled(h, responses[0].json()["id"])
        assert h.llm.billed == 1


async def test_upload_validation(harness):
    async with harness(max_file_bytes=1024) as h:
        r = await upload(h, [("files", ("x.pdf", b"hello", "application/pdf"))])
        assert r.status_code == 415

        big = ("files", ("x.pdf", b"%PDF-" + b"0" * 2048, "application/pdf"))
        assert (await upload(h, [big], key="k2")).status_code == 413

        r = await upload(h, [pdf_part("a.pdf", "a")], key="k3", data={"webhook_url": "ftp://nope"})
        assert r.status_code == 422

        r = await h.client.post("/v1/batches", files=[pdf_part("a.pdf", "a")], data=HOOK)
        assert r.status_code == 422


async def test_transient_errors_are_retried(harness):
    llm = ScriptedLLM([LLMServerError(503), LLMTimeout("slow"), LLMRateLimited(0.01)])
    async with harness(llm=llm, max_attempts=6) as h:
        batch = (await upload(h, [pdf_part("a.pdf", "alpha")])).json()
        await settled(h, batch["id"])
        doc = (await h.client.get(f"/v1/documents/{batch['documents'][0]['id']}")).json()

        assert doc["status"] == "done"
        assert doc["attempts"] == 4
        assert llm.calls == 4 and llm.billed == 1
        await until(lambda: len(h.sink.requests) == 1)
        assert h.sink.events[0]["type"] == "document.processed"


async def test_dead_letter_and_requeue(harness):
    llm = ScriptedLLM([LLMServerError(500)] * 100)
    async with harness(llm=llm, max_attempts=3) as h:
        batch = (await upload(h, [pdf_part("a.pdf", "alpha")])).json()
        assert (await settled(h, batch["id"]))["status"] == "completed_with_failures"

        dead = await dead_letters(h)
        assert len(dead) == 1
        assert dead[0]["kind"] == "extract" and dead[0]["attempts"] == 3
        assert llm.billed == 0
        await until(lambda: len(h.sink.requests) == 1)
        assert h.sink.events[0]["type"] == "document.failed"

        llm.failures.clear()
        resp = await h.client.post(f"/v1/dead-letters/{dead[0]['id']}/requeue")
        assert resp.status_code == 202
        assert (await settled(h, batch["id"]))["status"] == "completed"
        assert await dead_letters(h) == []
        assert llm.billed == 1
        await until(lambda: len(h.sink.requests) == 2)
        assert h.sink.events[1]["type"] == "document.processed"


async def test_corrupt_pdf_skips_retries(harness):
    async with harness() as h:
        bad = ("files", ("bad.pdf", b"%PDF-1.4 garbage", "application/pdf"))
        batch = (await upload(h, [bad])).json()
        await settled(h, batch["id"])
        dead = await dead_letters(h)
        assert dead[0]["attempts"] == 1
        assert "unreadable PDF" in dead[0]["last_error"]
        assert h.llm.calls == 0


async def test_identical_files_billed_once(harness):
    llm = ScriptedLLM(delay=0.05)
    async with harness(llm=llm) as h:
        same = [pdf_part("a.pdf", "same"), pdf_part("b.pdf", "same"), pdf_part("c.pdf", "same")]
        first = (await upload(h, same, key="k1")).json()
        await settled(h, first["id"])
        second = (await upload(h, same, key="k2")).json()
        await settled(h, second["id"])

        assert llm.calls == 1 and llm.billed == 1
        await until(lambda: len(h.sink.requests) == 6)


async def test_webhook_retries_keep_id_and_signature(harness):
    async with harness(sink_script=[500, 429, 200]) as h:
        batch = (await upload(h, [pdf_part("a.pdf", "alpha")])).json()
        await settled(h, batch["id"])
        await until(lambda: len(h.sink.requests) == 3)

        assert len({r["id"] for r in h.sink.requests}) == 1
        assert all(r["signature_ok"] for r in h.sink.requests)
        assert h.sink.requests[0]["id"] == h.sink.events[0]["id"]
        assert h.llm.billed == 1


async def test_rejected_webhook_goes_to_dlq_but_result_stays(harness):
    async with harness(sink_script=[400]) as h:
        batch = (await upload(h, [pdf_part("a.pdf", "alpha")])).json()
        await settled(h, batch["id"])
        dead = await until(lambda: dead_letters(h))
        assert dead[0]["kind"] == "webhook"

        doc = (await h.client.get(f"/v1/documents/{batch['documents'][0]['id']}")).json()
        assert doc["status"] == "done"
        assert doc["result"]["word_count"] == 1


async def test_flaky_llm_end_to_end(harness):
    llm = FlakyLLM(
        timeout_rate=0.1, rate_limit_rate=0.1, server_error_rate=0.1,
        timeout=0.1, latency=(0, 0.01), retry_after=(0.01, 0.02), seed=3,
    )
    async with harness(llm=llm, max_attempts=12, extract_workers=6) as h:
        files = [pdf_part(f"{i}.pdf", f"document number {i}") for i in range(12)]
        batch = (await upload(h, files)).json()
        assert (await settled(h, batch["id"]))["status"] == "completed"
        assert llm.billed == 12
        await until(lambda: len(h.sink.requests) == 12)


async def test_expired_lease_is_reclaimed_and_old_owner_fenced(tmp_path):
    db = Database(str(tmp_path / "q.db"))
    await db.open()
    try:
        async with db.tx() as conn:
            await conn.execute("INSERT INTO batches VALUES ('b', 'c', 'k', 'h', 'http://x', 0)")
            await conn.execute("INSERT INTO documents VALUES ('d', 'b', 'f.pdf', 's', 1, 'pending', NULL, NULL, 0, 0)")
            await jobs.enqueue(conn, "extract", "d", job_id="j")

        first = await jobs.claim(db, "extract", 0.05)
        assert first["attempts"] == 1
        assert await jobs.claim(db, "extract", 60) is None

        await asyncio.sleep(0.08)
        second = await jobs.claim(db, "extract", 60)
        assert second["id"] == "j" and second["attempts"] == 2

        with pytest.raises(LostLease):
            async with db.tx() as conn:
                await jobs.finish(conn, first, "done")
        async with db.tx() as conn:
            await jobs.finish(conn, second, "done")
    finally:
        await db.close()


def test_backoff_bounds():
    for attempt in range(1, 12):
        top = min(30.0, 2.0 ** (attempt - 1))
        for _ in range(50):
            assert top / 2 <= backoff(attempt, 1.0, 30.0) <= top
    assert backoff(1, 1.0, 30.0, retry_after=12.0) == 12.0
