from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class MvpResearchSettings:
    backend: str = "memory"
    database_url: str = "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent"
    artifact_store: str = "filesystem"
    artifact_local_dir: Path = Path("var/artifacts")
    s3_endpoint_url: str | None = None
    s3_bucket: str = "xuntradeagent"
    s3_access_key: str = ""
    s3_secret_key: str = ""

    @classmethod
    def from_environment(cls) -> "MvpResearchSettings":
        root = Path(__file__).resolve().parents[2]
        return cls(
            backend=os.getenv("MVP_RESEARCH_BACKEND", "memory").casefold(),
            database_url=os.getenv(
                "DATABASE_URL",
                "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent",
            ),
            artifact_store=os.getenv("ARTIFACT_STORE", "filesystem").casefold(),
            artifact_local_dir=Path(os.getenv("ARTIFACT_LOCAL_DIR", str(root / "var" / "artifacts"))),
            s3_endpoint_url=os.getenv("S3_ENDPOINT_URL") or None,
            s3_bucket=os.getenv("S3_BUCKET", "xuntradeagent"),
            s3_access_key=os.getenv("S3_ACCESS_KEY", ""),
            s3_secret_key=os.getenv("S3_SECRET_KEY", ""),
        )
