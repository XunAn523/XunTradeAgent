"""Resolve PostgreSQL connection URLs without embedding local credentials in code."""

from __future__ import annotations

import os


def resolve_environment_value(name: str) -> str:
    """Read a process variable, with a Windows user-environment fallback."""

    value = os.getenv(name, "").strip()
    if not value and os.name == "nt":
        try:
            import winreg

            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as registry:
                stored, _ = winreg.QueryValueEx(registry, name)
            if isinstance(stored, str):
                value = stored.strip()
        except (FileNotFoundError, OSError):
            pass
    return value


def resolve_database_url(*, required: bool = True) -> str:
    """Read ``DATABASE_URL`` from the process, then Windows user settings.

    A process environment variable remains authoritative so deployments and
    tests can inject an isolated database.  The Windows registry fallback
    allows newly configured local credentials to be discovered by a terminal
    that did not inherit the updated user environment yet.
    """

    value = resolve_environment_value("DATABASE_URL")
    if value:
        return value
    if required:
        raise RuntimeError(
            "DATABASE_URL is required for PostgreSQL-backed services. "
            "Configure a project-specific connection URL outside Git."
        )
    return ""
