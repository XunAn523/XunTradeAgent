"""Optional Windows VM launcher hook. No model or database credentials here."""
from pathlib import Path
import socket
import subprocess

from platforms.agent_trading_hub.adapters.local_bge import READER


def ensure(ssh, reader: Path = READER):
    """Called by the local operator's existing startup/health loop, never an API request."""
    if not reader.is_file():
        return
    try:
        with socket.create_connection(("127.0.0.1", 26548), timeout=.5):
            return
    except OSError:
        pass
    # Keep the existing host, key, BatchMode and pinned host-key options.
    options = ["-N", "-T", "-o", "ExitOnForwardFailure=yes", "-o", "ServerAliveInterval=15",
               "-o", "ServerAliveCountMax=2", "-L", "127.0.0.1:26548:127.0.0.1:26548"]
    with (reader.parent / "rag-link.log").open("ab") as log:
        subprocess.Popen([*ssh[:-1], *options, ssh[-1]], stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=log,
                         creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
