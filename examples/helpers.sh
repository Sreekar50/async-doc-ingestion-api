API=${API:-http://localhost:8000}
SINK=${SINK:-http://127.0.0.1:9001}

upload() {
  local key=$1 hook=$2 f out
  shift 2
  local args=()
  for f in "$@"; do args+=(-F "files=@$f"); done
  out=$(curl -s -i -X POST "$API/v1/batches" -H "Idempotency-Key: $key" -F "webhook_url=$SINK/$hook" "${args[@]}")
  echo "$out" | grep -iE '^(HTTP|idempotent-replayed)' | tr -d '\r'
  BATCH=$(echo "$out" | tail -n 1 | python3 -c 'import json, sys; print(json.load(sys.stdin).get("id", ""))' 2>/dev/null)
  echo "batch=$BATCH"
  echo "$out" | tail -n 1 | grep -o '"detail":"[^"]*"' || true
}

show() {
  curl -s "$API$1" | python3 -m json.tool
}

dl() {
  curl -s "$API/v1/dead-letters" | python3 -c '
import json, sys
rows = json.load(sys.stdin)
if not rows:
    print("(dead-letter queue is empty)")
for d in rows:
    print(d["id"], d["kind"], "attempts=%d" % d["attempts"], d["filename"], "|", d["last_error"])
'
}

requeue() {
  curl -s -X POST "$API/v1/dead-letters/$1/requeue"
  echo
}

jobs_now() {
python3 - <<'PY'
import sqlite3
db = sqlite3.connect("data/ingest.db")
print(dict(db.execute("select status, count(*) from jobs where kind = 'extract' group by status").fetchall()))
PY
}

crash_proof() {
python3 - <<'PY'
import sqlite3
db = sqlite3.connect("data/ingest.db")
one = lambda sql: db.execute(sql).fetchone()[0]
print("extract jobs that ran twice:", one("select count(*) from jobs where kind='extract' and attempts = 2"))
print("webhook jobs created       :", one("select count(*) from jobs where kind='webhook'"))
print("webhook jobs delivered     :", one("select count(*) from jobs where kind='webhook' and status='done'"))
PY
}
