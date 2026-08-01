from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from typing import Protocol


class SingleFlightCoordinator(Protocol):
    """Coordinates one cache-key refresh without coupling application code to Redis."""

    def lock(self, key: str) -> AbstractAsyncContextManager[None]: ...
