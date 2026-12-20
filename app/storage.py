import asyncio
import hashlib
import os
import uuid
from pathlib import Path

CHUNK = 1 << 20


class BadUpload(Exception):
    def __init__(self, status, detail):
        super().__init__(detail)
        self.status = status
        self.detail = detail


def _publish(tmp, dest):
    if dest.exists():
        return
    with tmp.open("rb+") as f:
        os.fsync(f.fileno())
    os.replace(tmp, dest)


class BlobStore:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def path(self, sha256):
        return self.root / f"{sha256}.pdf"

    async def ingest(self, upload, max_bytes):
        digest = hashlib.sha256()
        size = 0
        tmp = self.root / f"{uuid.uuid4().hex}.tmp"
        try:
            with tmp.open("wb") as out:
                while chunk := await upload.read(CHUNK):
                    if size == 0 and not chunk.startswith(b"%PDF-"):
                        raise BadUpload(415, "not a PDF")
                    size += len(chunk)
                    if size > max_bytes:
                        raise BadUpload(413, f"larger than {max_bytes} bytes")
                    digest.update(chunk)
                    out.write(chunk)
            if size == 0:
                raise BadUpload(422, "empty file")
            sha = digest.hexdigest()
            await asyncio.to_thread(_publish, tmp, self.path(sha))
            return sha, size
        finally:
            tmp.unlink(missing_ok=True)
