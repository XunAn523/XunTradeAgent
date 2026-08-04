"""Standalone Agent service entrypoint reserved for the gRPC deployment boundary.

The local MVP mounts the same application service behind apps.api so the frontend
can run with one backend process.  This module keeps the future deployable service
boundary explicit without duplicating business rules.
"""

from __future__ import annotations

from apps.agent_service.bootstrap import build_agent_services

__all__ = ["build_agent_services"]
