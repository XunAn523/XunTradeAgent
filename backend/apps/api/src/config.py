from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ApiSettings:
    title: str = "XunTradeAgent API"
    version: str = "0.1.0"
    cors_origins: tuple[str, ...] = ("http://127.0.0.1:5173", "http://localhost:5173")

    @classmethod
    def from_environment(cls) -> "ApiSettings":
        configured = os.getenv("CORS_ALLOWED_ORIGINS")
        if not configured:
            return cls()
        return cls(cors_origins=tuple(origin.strip() for origin in configured.split(",") if origin.strip()))
