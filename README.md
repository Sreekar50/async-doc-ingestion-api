# Resilient async document ingestion API

A small backend service that takes bulk PDF uploads, extracts structured JSON from them in background workers through a (simulated, deliberately flaky) LLM API, and delivers each result to the client's webhook.

The point of the project is the failure handling: idempotent uploads, exponential backoff with jitter, dead-letter queues, crash recovery, and no duplicate billing.

```
 client ──POST /v1/batches──▶ FastAPI ──▶ SQLite (batches, documents, jobs, extractions)
                                              ▲   │
                             lease / complete │   ▼ claim
                                       extract workers ──▶ FlakyLLM (timeouts, 429s, 500s)
                                       webhook workers ──▶ client webhook (signed, retried)
```

The queue is a table in SQLite, so there is nothing to install besides Python. Workers run inside the API process.

## Requirements

Python 3.10 or newer (tested on 3.10 and 3.12). On Windows, use WSL and keep the project on the Linux filesystem (`~/...`), not under `/mnt/c`. SQLite is much slower and less reliable on the Windows drive.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run the API

```bash
uvicorn app.main:app --port 8000
```

The first start creates `data/` with the SQLite database and the uploaded PDFs. Delete `data/` to reset everything.

Try it with the sample files (receiver in one terminal, upload in another):

```bash
uvicorn examples.sink:app --port 9001

curl -i -X POST localhost:8000/v1/batches \
  -H "Idempotency-Key: first-try" \
  -F webhook_url=http://127.0.0.1:9001/ok \
  -F files=@examples/sample1.pdf -F files=@examples/sample2.pdf
```

`examples/sink.py` is a tiny webhook receiver that verifies the signature and prints every delivery. Any webhook URL works, for example one from webhook.site.

## API

| Endpoint | Purpose |
|---|---|
| `POST /v1/batches` | Multipart upload: `files` (repeat), `webhook_url`. Needs an `Idempotency-Key` header. `X-Client-Id` is optional and scopes keys per client. Returns 202, or 200 with `Idempotent-Replayed: true` on a replay. |
| `GET /v1/batches/{id}` | Batch status (`processing`, `completed`, `completed_with_failures`) and per-document status. |
| `GET /v1/documents/{id}` | Extracted result, attempts so far, last error. |
| `GET /v1/dead-letters` | Jobs that gave up (`kind` is `extract` or `webhook`). |
| `POST /v1/dead-letters/{id}/requeue` | Give a dead job a fresh set of attempts. |
| `GET /v1/stats` | Job counts by state, plus LLM calls versus calls billed. |
| `GET /healthz` | Liveness. |

Webhook events are `document.processed` and `document.failed`. Each request carries `X-Webhook-Id` (stable across retries, use it to dedupe), `X-Webhook-Timestamp` and `X-Webhook-Signature` (`sha256=` HMAC of `"<timestamp>.<body>"` with the shared secret).

## Configuration

Every setting can be overridden with an `INGEST_<NAME>` environment variable (see `app/config.py`).

| Variable | Default | Meaning |
|---|---|---|
| `INGEST_DB_PATH` / `INGEST_BLOB_DIR` | `data/ingest.db` / `data/blobs` | Where state lives |
| `INGEST_WEBHOOK_SECRET` | `dev-secret` | HMAC key for webhooks, change it outside local use |
| `INGEST_MAX_FILES_PER_BATCH` / `INGEST_MAX_FILE_BYTES` | 50 / 20 MB | Upload limits |
| `INGEST_EXTRACT_WORKERS` / `INGEST_WEBHOOK_WORKERS` | 4 / 2 | Concurrency |
| `INGEST_MAX_ATTEMPTS` | 6 | Tries per job before dead-lettering |
| `INGEST_BACKOFF_BASE` / `INGEST_BACKOFF_CAP` | 1s / 60s | Exponential backoff bounds |
| `INGEST_LEASE_SECONDS` | 60 | How long a worker owns a job before others may take it |
| `INGEST_LLM_TIMEOUT` | 10s | Per-call LLM timeout |
| `INGEST_LLM_TIMEOUT_RATE` / `_RATE_LIMIT_RATE` / `_SERVER_ERROR_RATE` | 0.10 / 0.15 / 0.15 | Simulated failure rates |
| `INGEST_WEBHOOK_TIMEOUT` | 10s | Per-delivery timeout |

## Run the tests

```bash
pip install -r requirements-dev.txt
pytest
```

14 tests, about a second. They run the real app and workers against a temporary database, with a scripted LLM and a fake webhook receiver. They cover idempotent replays and races, validation, retries, dead-lettering and requeue, billing once per distinct file, webhook retries and signatures, lease reclaim and fencing, and backoff bounds.

## See every failure path

This walks through each failure mode with real commands. You need three terminals in the project folder (venv active). Wherever the notes say "fresh files", the PDFs must not have been uploaded before, because results are cached by file content and cached files skip the LLM.

Terminal 1, the receiver (it has switchable behaviour per URL: `/ok`, `/flaky`, `/reject`, `/slow`, `/outage`):

```bash
uvicorn examples.sink:app --port 9001
```

Terminal 2, the API with short timeouts so things happen quickly:

```bash
rm -rf data
INGEST_BACKOFF_BASE=0.5 INGEST_LLM_TIMEOUT=2 INGEST_WEBHOOK_TIMEOUT=2 uvicorn app.main:app --port 8000
```

Terminal 3, the client. This creates sample PDFs and loads the helper commands `upload`, `show`, `dl` (list dead letters) and `requeue`:

```bash
python examples/make_samples.py 120
source examples/helpers.sh
```

The helpers need bash or zsh. If you edit `helpers.sh` on Windows, keep LF line endings.

**1. Flaky LLM, retried automatically.** The simulated LLM fails about 40% of calls.

```bash
upload s1 ok examples/generated/doc{1..10}.pdf
sleep 15; show /v1/stats
```

`llm.calls` is higher than `llm.billed`, and `billed` is exactly 10. The API terminal shows lines like `attempt 1 failed (LLMRateLimited ...), retrying in 2.22s`.

**2. Idempotency.**

```bash
upload s1 ok examples/generated/doc{1..10}.pdf
upload s1 ok examples/generated/doc{11..20}.pdf
upload s1-again ok examples/generated/doc{1..10}.pdf
sleep 4; show /v1/stats
```

The first call returns `200` with `idempotent-replayed: true` and the same batch id. The second returns `422` because the key was reused with a different body. The third is a new batch, but `llm.calls` does not move because identical files are served from the cache.

**3. Input validation.**

```bash
echo hello > /tmp/notpdf.pdf
upload bad-type ok /tmp/notpdf.pdf
curl -s -i -X POST $API/v1/batches -F webhook_url=$SINK/ok -F files=@examples/sample1.pdf | head -1
curl -s -X POST $API/v1/batches -H "Idempotency-Key: v3" -F webhook_url=ftp://nope -F files=@examples/sample1.pdf
upload too-many ok examples/generated/doc{1..60}.pdf
```

Responses are `415` (not a PDF), `422` (missing `Idempotency-Key`), `422` (bad webhook URL) and `413` (more than 50 files).

**4. Corrupt PDF, dead-lettered without retries.**

```bash
upload bad1 ok examples/bad.pdf
sleep 2; dl
```

One attempt, then dead (`unreadable PDF`). The receiver prints a `document.failed` event. Copy the id from `dl` and run `requeue <id>`: it fails again, because the file really is broken.

**5. Webhook delivery failures.** Fresh files, one scenario each:

```bash
upload w-flaky flaky examples/generated/doc21.pdf
sleep 10
```
The receiver shows one event id delivered three times: 500, then 429 with `Retry-After: 2`, then 200, every time with `signature_ok=True`.

```bash
upload w-reject reject examples/generated/doc22.pdf
sleep 10; dl; show /v1/batches/$BATCH
```
The receiver answers 400, so the webhook goes straight to the dead-letter queue as `webhook`. The batch is still `completed` and the result is still available through the API.

```bash
upload w-slow slow examples/generated/doc23.pdf
sleep 40; dl
```
The receiver sleeps 5s but the timeout is 2s, so all 6 attempts time out and the webhook is dead-lettered (`ReadTimeout`).

```bash
upload w-outage outage examples/generated/doc24.pdf
sleep 20; dl
curl -X POST localhost:9001/control/up
requeue <the webhook id for doc24.pdf>
```
The receiver is "down" (503) until you bring it up. After the requeue it is delivered on attempt 7.

**6. LLM keeps failing, then recovers.** Stop the API (Ctrl+C) and restart it with a broken LLM:

```bash
INGEST_LLM_SERVER_ERROR_RATE=1 INGEST_LLM_TIMEOUT_RATE=0 INGEST_LLM_RATE_LIMIT_RATE=0 \
INGEST_MAX_ATTEMPTS=3 INGEST_BACKOFF_BASE=0.5 uvicorn app.main:app --port 8000
```

```bash
upload llm-dead ok examples/generated/doc30.pdf
sleep 6; dl; show /v1/stats
```
After 3 attempts the job is dead, `billed` is 0, and a `document.failed` event is sent. Now stop the API, start it again with a healthy LLM (`INGEST_LLM_SERVER_ERROR_RATE=0 INGEST_LLM_TIMEOUT_RATE=0 INGEST_LLM_RATE_LIMIT_RATE=0 INGEST_LEASE_SECONDS=5 uvicorn app.main:app --port 8000`), then:

```bash
dl
requeue <the extract id for doc30.pdf>
```
The dead job survived the restart, and now it completes and sends `document.processed`.

**7. Crash mid-processing.** This shows that if the API process dies while it is working, nothing is lost and nothing is sent twice.

Setup: stop the API, then start it clean with a healthy LLM and a short lease (the default lease is 60s, which would make you wait a minute):

```bash
rm -rf data
INGEST_LLM_SERVER_ERROR_RATE=0 INGEST_LLM_TIMEOUT_RATE=0 INGEST_LLM_RATE_LIMIT_RATE=0 \
INGEST_LEASE_SECONDS=5 uvicorn app.main:app --port 8000
```

A. Upload 45 fresh files, then kill the API 0.6 seconds later (`kill -9` gives it no chance to clean up):

```bash
upload crash ok examples/generated/doc{61..105}.pdf; sleep 0.6; pkill -9 -f "uvicorn app.main"
```

B. Look at the jobs right after the crash (`jobs_now` reads the database directly):

```bash
jobs_now
```
```
{'done': 9, 'queued': 32, 'running': 4}
```
`done` finished before the crash, `queued` hasn't started, and `running` is what matters: those 4 jobs were in the middle of work when the process died, and nobody is working on them now. Your numbers will differ, but `running` should be above 0. If it is 0, the kill came too early or too late: repeat with other fresh files and a different `sleep` (0.3 or 1).

C. Restart the API (same command as above, without `rm -rf data`) and look straight away:

```bash
jobs_now
```
```
{'done': 41, 'running': 4}
```
The queued jobs were picked up at once. The 4 `running` jobs stay stuck for a few seconds, because their 5-second lease has not expired and no other worker may take them.

D. Wait for the leases to expire:

```bash
sleep 10; jobs_now
show /v1/batches/$BATCH | grep -E '^    "status"'
```
```
{'done': 45}
    "status": "completed",
```
The abandoned jobs were taken over and finished. Nothing is left stuck.

E. Check that the recovery was correct:

```bash
crash_proof
```
```
extract jobs that ran twice: 4
webhook jobs created       : 45
webhook jobs delivered     : 45
```
Only the 4 interrupted jobs ran twice, which matches the `running` count in step B. There are exactly 45 webhooks for 45 documents, not 49, because an interrupted job never committed its first attempt, so it only queued a webhook after its second attempt succeeded. The receiver terminal shows 45 `document.processed` lines for this run. (In a rare case, an interrupted LLM call can be paid for twice. That is the at-least-once limit below.)

Clean up afterwards with `rm -rf data examples/generated`.

## How failure is handled

Uploads are idempotent per `(X-Client-Id, Idempotency-Key)`. The lookup and the insert happen in one write transaction, so concurrent retries can't create two batches. A replay returns the original batch, and the same key with a different body gets a 422. Separately, results are cached by file hash and a per-hash lock stops two workers paying for the same new file at once.

Timeouts, 429s and 5xx from the LLM are retried with jittered exponential backoff, honouring `Retry-After`. A 429 also pauses every extract worker for that long. Broken PDFs aren't retried. Once a job runs out of attempts it goes to the dead-letter table, the document is marked failed, a `document.failed` webhook goes out, and you can requeue it through the API after fixing whatever broke.

Jobs are leased. If a worker dies, the lease expires and another worker picks the job up; a worker that comes back late can't overwrite the new result. The document update, job completion and webhook job are written in one transaction, so a result is never saved without its notification. Webhooks are retried the same way as extraction (own jobs, own DLQ), signed with HMAC, and keep the same `X-Webhook-Id` across attempts so receivers can dedupe.

Write transactions inside the process go through one fair lock, so workers and request handlers queue up instead of racing SQLite's single write lock. SQLite's busy timeout still covers the case of several processes sharing one database file.

## Limits

* Delivery is at-least-once, for extraction and for webhooks.
* The per-hash lock is per process. With several API processes, two of them could rarely both bill the same brand-new file.
* Uploaded PDFs and idempotency keys are never expired. A real deployment needs a retention policy.
* No auth, no SSRF filtering on `webhook_url` (private ranges should be blocked), SQLite only. For multi-node you would move the queue to Postgres with `FOR UPDATE SKIP LOCKED`.

## Layout

```
app/main.py      HTTP API and worker startup
app/worker.py    extraction and webhook handlers, retry and backoff, dead-lettering
app/jobs.py      queue primitives: enqueue, claim with lease, fenced finish, requeue
app/db.py        SQLite schema, connection pool, write transactions
app/llm.py       simulated flaky LLM
app/pdf.py       text extraction        app/storage.py  streaming content-addressed blob store
tests/           pytest suite           examples/       sample PDFs, webhook receiver, demo helpers
```
