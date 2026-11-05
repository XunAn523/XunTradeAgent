from pathlib import Path
import os
import subprocess

import pytest

from apps.market_gateway.config import MarketGatewaySettings
from platforms.shared.runtime.database import resolve_environment_value


def test_isolated_settings_do_not_read_local_file_or_registry(monkeypatch) -> None:
    monkeypatch.setenv("XUNTRADE_LOAD_LOCAL_CONFIG", "0")
    monkeypatch.delenv("DATABASE_URL", raising=False)
    def forbidden(*args, **kwargs):
        raise AssertionError("Workstation configuration must not be read")
    monkeypatch.setattr(Path, "read_text", forbidden)
    if os.name == "nt":
        import winreg
        monkeypatch.setattr(winreg, "OpenKey", forbidden)
    assert resolve_environment_value("DATABASE_URL") == ""
    assert MarketGatewaySettings.from_environment().catalog_backend == "seeded"


def test_explicit_empty_value_disables_user_environment_fallback(monkeypatch) -> None:
    monkeypatch.setenv("XUNTRADE_LOAD_LOCAL_CONFIG", "1")
    monkeypatch.setenv("DATABASE_URL", "")
    if os.name == "nt":
        import winreg
        def forbidden(*args, **kwargs):
            raise AssertionError("Explicitly cleared credentials must stay empty")
        monkeypatch.setattr(winreg, "OpenKey", forbidden)
    assert resolve_environment_value("DATABASE_URL") == ""


def test_invalid_local_config_switch_fails_explicitly(monkeypatch) -> None:
    monkeypatch.setenv("XUNTRADE_LOAD_LOCAL_CONFIG", "typo")
    with pytest.raises(ValueError, match="XUNTRADE_LOAD_LOCAL_CONFIG"):
        MarketGatewaySettings.from_environment()


@pytest.mark.skipif(os.name != "nt", reason="Windows launcher contract")
def test_powershell_launcher_uses_project_python() -> None:
    backend = Path(__file__).resolve().parents[2]
    for script in ("start_local_api.ps1", "start_local_workers.ps1"):
        result = subprocess.run(
            ["powershell", "-NoProfile", "-File", str(backend / "scripts" / script), "-Check"],
            capture_output=True, text=True, encoding="utf-8", cwd=backend, timeout=15,
        )
        assert result.returncode == 0, result.stderr
        assert str(backend / ".venv" / "Scripts" / "python.exe").casefold() in result.stdout.casefold()
