"""Owned lifecycle and failure behavior with explicit in-memory protocol peers."""

import asyncio
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.requests import Request

import leasefinder.api as api
from leasefinder.client import Client
from leasefinder.models import Configuration, DiscoveryError, Lease, Registration
from leasefinder.registry import Registry

CONFIG = Configuration(20085, 20086, 20087)


class Peer:
    def __init__(self, runtime, registry):
        self.runtime, self.registry = runtime, registry
        self.closed = False
        self.deregistered = False
        self.heartbeat_count = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        self.closed = True

    async def _request(self, *_):
        return {"pid": os.getpid(), "incarnation": self.runtime.incarnation}

    async def health(self):
        return SimpleNamespace(boot_epoch=self.registry.boot_epoch)

    async def register(self, request):
        return Lease(**self.registry.register(request)[0])

    async def heartbeat(self, identity):
        self.heartbeat_count += 1
        return Lease(**self.registry.heartbeat(identity))

    async def deregister(self, identity):
        self.deregistered = True
        return self.registry.deregister(identity)


def test_instance_step_register_renew_and_new_registry_boot():
    runtime = api.InstanceRuntime(CONFIG, "alpha")
    peer = Peer(runtime, Registry(CONFIG))
    runtime.client = peer

    async def run():
        await runtime.step()
        first = runtime.lease
        await runtime.step()
        assert runtime.renewals == 1 and runtime.membership == "registered"
        peer.registry = Registry(CONFIG)
        with pytest.raises(DiscoveryError, match="stale_lease"):
            await runtime.step()
        assert runtime.lease is None
        await runtime.step()
        assert runtime.lease.boot_epoch != first.boot_epoch

    asyncio.run(run())


def test_instance_refuses_port_reused_by_other_process():
    runtime = api.InstanceRuntime(CONFIG, "alpha")
    peer = Peer(runtime, Registry(CONFIG))

    async def wrong(*_):
        return {"pid": -1, "incarnation": runtime.incarnation}

    peer._request = wrong
    runtime.client = peer
    with pytest.raises(DiscoveryError, match="self_identity_mismatch"):
        asyncio.run(runtime.step())
    assert peer.registry.health()["lifetime_count"] == 0


def test_instance_cancel_deregisters_and_closes_client(monkeypatch):
    runtime = api.InstanceRuntime(CONFIG, "alpha")
    peer = Peer(runtime, Registry(CONFIG))
    monkeypatch.setattr(api, "Client", lambda _: peer)
    original_sleep = asyncio.sleep

    async def run():
        task = asyncio.create_task(runtime.run())
        while runtime.lease is None:
            await original_sleep(0.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
    assert peer.deregistered and peer.closed and runtime.client is None
    assert peer.registry.health()["active_count"] == 0


def test_instance_recovery_is_bounded_and_visible(monkeypatch):
    runtime = api.InstanceRuntime(CONFIG, "alpha")
    peer = Peer(runtime, Registry(CONFIG))

    async def unavailable(*_):
        raise DiscoveryError("endpoint_unavailable", 503)

    peer._request = unavailable

    async def no_wait(_):
        return None

    monkeypatch.setattr(api, "Client", lambda _: peer)
    monkeypatch.setattr(api.asyncio, "sleep", no_wait)
    asyncio.run(runtime.run())
    assert runtime.failures == 12 and runtime.membership == "recovery_exhausted"
    assert peer.closed and runtime.client is None


def test_report_pipe_is_private_bounded_and_closed():
    read, write = os.pipe()
    runtime = api.InstanceRuntime(CONFIG, "alpha", write)
    registry = Registry(CONFIG)
    request = Registration(
        boot_epoch=registry.boot_epoch,
        service_id="echo",
        instance_id="alpha",
        endpoint=CONFIG.endpoint("alpha"),
        incarnation=runtime.incarnation,
        attempt_id="a" * 32,
    )
    runtime.lease = Lease(**registry.register(request)[0])
    try:
        runtime.report(request)
        value = json.loads(os.read(read, 2001))
        assert value["lease"]["lease_token"] == runtime.lease.lease_token
        assert runtime.report_fd is None
        with pytest.raises(OSError):
            os.fstat(write)
        assert runtime.lease.lease_token not in json.dumps(runtime.health())
    finally:
        os.close(read)


def test_invalid_report_descriptor(tmp_path):
    with (tmp_path / "regular").open("wb") as stream:
        with pytest.raises(DiscoveryError, match="invalid_report_descriptor"):
            api.InstanceRuntime(CONFIG, "alpha", stream.fileno())


def test_upload_whole_deadline():
    async def receive():
        await asyncio.sleep(3)
        return {"type": "http.request", "body": b"{}", "more_body": False}

    request = Request({"type": "http", "headers": []}, receive)
    with pytest.raises(DiscoveryError, match="upload_timeout"):
        asyncio.run(api.parsed(request, Registration))


def test_client_requires_context_and_valid_deadline():
    for deadline in (0, -1, 3, True):
        with pytest.raises(ValueError):
            Client(CONFIG, deadline=deadline)
    with pytest.raises(DiscoveryError, match="client_not_open"):
        asyncio.run(Client(CONFIG).health())


def demo_module():
    path = Path(__file__).resolve().parents[1] / "scripts/demo.py"
    spec = importlib.util.spec_from_file_location("owned_discovery_demo", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_demo_redacts_token_and_rejects_symlinks_hardlinks(tmp_path):
    demo = demo_module()
    raw = {"lease_token": "a" * 32, "nested": [{"lease_token": "b" * 32}]}
    receipt = tmp_path / "receipt.json"
    demo.save(receipt, tmp_path, raw)
    public = receipt.read_text()
    assert "a" * 32 not in public and "b" * 32 not in public
    target = tmp_path / "target"
    target.write_text("unchanged")
    symlink = tmp_path / "link"
    symlink.symlink_to(target)
    with pytest.raises(ValueError):
        demo.save(symlink, tmp_path, raw)
    hardlink = tmp_path / "hard"
    os.link(target, hardlink)
    with pytest.raises(ValueError):
        demo.save(hardlink, tmp_path, raw)
    assert target.read_text() == "unchanged"


def test_demo_failure_retains_partial_receipt_and_cleans_owned_sockets(
    tmp_path, monkeypatch, capsys
):
    demo = demo_module()

    async def fail(lab, receipt, checkpoint):
        receipt["checks"]["injected_fixture_marker"] = True
        checkpoint()
        raise AssertionError("fixture failure")

    monkeypatch.setattr(demo, "exercise", fail)
    monkeypatch.setattr(demo.signal, "signal", lambda *_: None)
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("PROJECT100_EVIDENCE_DIR", raising=False)
    with pytest.raises(SystemExit) as result:
        demo.main()
    assert result.value.code == 1
    printed = json.loads(capsys.readouterr().out)
    retained = json.loads((tmp_path / "evidence/runtime.json").read_text())
    assert printed == retained and retained["status"] == "FAIL"
    assert retained["checks"]["injected_fixture_marker"] is True
    assert all(retained["cleanup"].values())
    assert list((tmp_path / ".scratch").iterdir()) == []
