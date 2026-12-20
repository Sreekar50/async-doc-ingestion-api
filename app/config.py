import os
from dataclasses import dataclass, fields


@dataclass(frozen=True)
class Settings:
    db_path: str = "data/ingest.db"
    blob_dir: str = "data/blobs"
    webhook_secret: str = "dev-secret"
    max_files_per_batch: int = 50
    max_file_bytes: int = 20 * 1024 * 1024
    extract_workers: int = 4
    webhook_workers: int = 2
    poll_interval: float = 0.25
    lease_seconds: float = 60.0
    shutdown_grace: float = 10.0
    max_attempts: int = 6
    backoff_base: float = 1.0
    backoff_cap: float = 60.0
    webhook_timeout: float = 10.0
    llm_timeout: float = 10.0
    llm_timeout_rate: float = 0.10
    llm_rate_limit_rate: float = 0.15
    llm_server_error_rate: float = 0.15

    @classmethod
    def from_env(cls):
        values = {}
        for f in fields(cls):
            raw = os.environ.get("INGEST_" + f.name.upper())
            if raw is not None:
                values[f.name] = f.type(raw)
        return cls(**values)
