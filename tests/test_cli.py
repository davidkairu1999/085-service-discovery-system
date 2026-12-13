"""CLI protocol tests mock server startup; no real service stack is launched."""

import json
import sys

import pytest
import uvicorn

import leasefinder.__main__ as cli


@pytest.mark.parametrize("role", ["registry", "instance"])
def test_server_configuration(monkeypatch, role):
    args = [
        "leasefinder",
        role,
        "--registry-port",
        "21085",
        "--alpha-port",
        "21086",
        "--beta-port",
        "21087",
    ]
    if role == "instance":
        args += ["--instance", "beta"]
    captured = {}
    monkeypatch.setattr(sys, "argv", args)
    monkeypatch.setattr(uvicorn, "run", lambda app, **kwargs: captured.update(kwargs))
    cli.main()
    assert captured["host"] == "127.0.0.1"
    assert captured["port"] == (21085 if role == "registry" else 21087)
    assert captured["workers"] == 1 and captured["access_log"] is False


@pytest.mark.parametrize("command", ["request", "discover"])
def test_client_command_outputs_json(monkeypatch, capsys, command):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "leasefinder",
            command,
            "--registry-port",
            "21085",
            "--alpha-port",
            "21086",
            "--beta-port",
            "21087",
        ],
    )

    async def fake(configuration, request):
        return {"actual_model": False, "request_command": request}

    monkeypatch.setattr(cli, "command_client", fake)
    cli.main()
    assert json.loads(capsys.readouterr().out)["request_command"] == (command == "request")


def test_invalid_configuration_fails_before_server(monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "leasefinder",
            "registry",
            "--registry-port",
            "1",
            "--alpha-port",
            "1",
            "--beta-port",
            "2",
        ],
    )
    with pytest.raises(SystemExit) as error:
        cli.main()
    assert error.value.code == 1
    assert "invalid_owned_ports" in capsys.readouterr().err
