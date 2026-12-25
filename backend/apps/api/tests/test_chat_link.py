from unittest.mock import MagicMock

from scripts import guard_chat_link as link


def test_only_restore_the_dedicated_local_forward(monkeypatch, tmp_path):
    start, connect = MagicMock(), MagicMock()
    monkeypatch.setattr(link.subprocess, "Popen", start)
    monkeypatch.setattr(link.socket, "create_connection", connect)
    ssh = ["ssh.exe", "-o", "StrictHostKeyChecking=yes", "user@vm"]
    config = tmp_path / "reader"
    link.ensure(ssh, config)
    connect.assert_not_called()
    config.touch()
    link.ensure(ssh, config)
    start.assert_not_called()
    connect.side_effect = OSError()
    link.ensure(ssh, config)
    command = start.call_args.args[0]
    assert command[:3] == ssh[:3] and command[-1] == ssh[-1]
    assert command[-3:-1] == ["-L", "127.0.0.1:26548:127.0.0.1:26548"]
    assert "-N" in command and "ExitOnForwardFailure=yes" in command
