"""Protocol fixtures exercise real validation; they are not live-stack evidence."""

import asyncio
import json
import os
import socket
import time
import uuid

import httpx
import pytest
from fastapi.testclient import TestClient

from leasefinder.__main__ import validate_listener
from leasefinder.api import InstanceRuntime, instance_app, registry_app
from leasefinder.client import Client
from leasefinder.models import Configuration, DiscoveryError, decode

CONFIG = Configuration(19085, 19086, 19087)


class Stream(httpx.AsyncByteStream):
    def __init__(self, chunks, delay=0):
        self.chunks, self.delay, self.closed = chunks, delay, False

    async def __aiter__(self):
        for chunk in self.chunks:
            await asyncio.sleep(self.delay)
            yield chunk

    async def aclose(self):
        self.closed = True


def response(value, status=200, headers=None):
    return httpx.Response(status, stream=Stream([json.dumps(value).encode()]), headers=headers)


def test_registry_http_lifecycle_and_token_privacy():
    with TestClient(registry_app(CONFIG)) as client:
        health = client.get("/health").json()
        body = dict(
            boot_epoch=health["boot_epoch"],
            service_id="echo",
            instance_id="alpha",
            endpoint=CONFIG.endpoint("alpha"),
            incarnation=uuid.uuid4().hex,
            attempt_id=uuid.uuid4().hex,
        )
        first = client.post("/registrations", json=body)
        assert first.status_code == 201
        assert client.post("/registrations", json=body).status_code == 200
        lease = first.json()
        identity = {
            key: lease[key]
            for key in ("boot_epoch", "service_id", "instance_id", "generation", "lease_token")
        }
        assert client.post("/heartbeats", json=identity).status_code == 200
        public = client.get("/discover/echo").text + client.get("/health").text
        assert lease["lease_token"] not in public
        assert client.post("/deregistrations", json=identity).status_code == 200
        assert client.post("/deregistrations", json=identity).status_code == 409
        assert client.get("/discover/other").status_code == 404


@pytest.mark.parametrize(
    "raw,status",
    [
        (b'{"x":1,"x":2}', 422),
        (b'{"x":NaN}', 422),
        (b"[]", 422),
        (b"{" * 4100, 413),
        (b'{"extra":1}', 422),
    ],
)
def test_bad_http_body(raw, status):
    with TestClient(registry_app(CONFIG)) as client:
        assert client.post("/registrations", content=raw).status_code == status
        assert client.post("/heartbeats", content=raw).status_code == status


def test_encoded_upload_rejected():
    with TestClient(registry_app(CONFIG)) as client:
        assert (
            client.post(
                "/registrations", content=b"{}", headers={"content-encoding": "gzip"}
            ).status_code
            == 415
        )


@pytest.mark.parametrize(
    "raw", [b"\xff", b"null", b'{"a":Infinity}', b'{"a":1e999}', b'{"a":1,"a":2}']
)
def test_strict_decode(raw):
    with pytest.raises(DiscoveryError):
        decode(raw)


def test_discovery_client_rejects_forged_endpoint_before_work_request():
    epoch = uuid.uuid4().hex
    calls = []

    def handler(request):
        calls.append(str(request.url))
        return response(
            {
                "boot_epoch": epoch,
                "service_id": "echo",
                "instances": [
                    {
                        "boot_epoch": epoch,
                        "service_id": "echo",
                        "instance_id": "alpha",
                        "generation": 1,
                        "incarnation": uuid.uuid4().hex,
                        "endpoint": "http://127.0.0.1:9",
                        "remaining_seconds": 2.0,
                    }
                ],
            }
        )

    async def run():
        async with Client(CONFIG, transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(DiscoveryError, match="endpoint_not_allowed"):
                await client.request()
        assert client._client is None

    asyncio.run(run())
    assert calls == [CONFIG.registry_url + "/discover/echo"]


@pytest.mark.parametrize("kind", ["too_large", "encoded", "redirect", "wrong_schema"])
def test_client_rejects_bad_responses(kind):
    def handler(_):
        if kind == "too_large":
            return httpx.Response(200, stream=Stream([b"x" * 4096, b"x"]))
        if kind == "encoded":
            return response({}, headers={"content-encoding": "gzip"})
        if kind == "redirect":
            return response({}, status=302, headers={"location": "http://example.com"})
        return response({"status": "fabricated"})

    async def run():
        async with Client(CONFIG, transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(DiscoveryError):
                await client.health()

    asyncio.run(run())


def test_slow_drip_whole_deadline_closes_stream_and_client():
    stream = Stream([b"{" for _ in range(100)], delay=0.02)

    async def run():
        async with Client(
            CONFIG,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream)),
            deadline=0.08,
        ) as client:
            started = time.monotonic()
            with pytest.raises(DiscoveryError, match="endpoint_unavailable"):
                await client.health()
            assert time.monotonic() - started < 0.5
        assert client._client is None and stream.closed

    asyncio.run(run())


def test_listener_validation_leaves_original_open():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        validate_listener(listener.fileno(), port)
        assert listener.fileno() >= 0
        with pytest.raises(DiscoveryError):
            validate_listener(listener.fileno(), port + 1)
    read, write = os.pipe()
    try:
        with pytest.raises(DiscoveryError):
            validate_listener(read, 19085)
    finally:
        os.close(read)
        os.close(write)


def test_instance_health_and_work_have_no_token(monkeypatch):
    async def fake_run(self):
        self.membership = "uncertain"
        await asyncio.sleep(10)

    monkeypatch.setattr(InstanceRuntime, "run", fake_run)
    with TestClient(instance_app(CONFIG, "alpha")) as client:
        assert client.get("/health").json()["membership"] == "uncertain"
        assert client.get("/work").json()["message"] == "Fictional Harbor service response"
        assert "lease_token" not in client.get("/health").text


def test_typed_client_full_registry_protocol_without_network():
    from leasefinder.client import credential
    from leasefinder.models import Registration

    app = registry_app(CONFIG)

    async def run():
        async with Client(CONFIG, transport=httpx.ASGITransport(app=app)) as client:
            with pytest.raises(DiscoveryError, match="no_instances"):
                await client.request()
            epoch = (await client.health()).boot_epoch
            body = Registration(
                boot_epoch=epoch,
                service_id="echo",
                instance_id="alpha",
                endpoint=CONFIG.endpoint("alpha"),
                incarnation=uuid.uuid4().hex,
                attempt_id=uuid.uuid4().hex,
            )
            lease = await client.register(body)
            renewed = await client.heartbeat(credential(lease))
            assert renewed.generation == lease.generation
            assert len((await client.discover()).instances) == 1
            await client.deregister(credential(lease))
            assert (await client.discover()).instances == []

    asyncio.run(run())


def test_work_identity_is_bound_to_discovered_incarnation():
    from leasefinder.models import Endpoint

    record = Endpoint(
        boot_epoch="a" * 32,
        service_id="echo",
        instance_id="alpha",
        generation=1,
        incarnation="b" * 32,
        endpoint=CONFIG.endpoint("alpha"),
        remaining_seconds=1.0,
    )
    value = {
        "service_id": "echo",
        "instance_id": "alpha",
        "incarnation": "c" * 32,
        "message": "Fictional Harbor service response",
        "pid": 123,
    }

    async def run():
        async with Client(
            CONFIG, transport=httpx.MockTransport(lambda _: response(value))
        ) as client:
            with pytest.raises(DiscoveryError, match="instance_identity_mismatch"):
                await client.request_instance(record)
            value["incarnation"] = "b" * 32
            assert (await client.request_instance(record)).pid == 123

    asyncio.run(run())


def test_discovery_rejects_duplicate_records_and_boot_mismatch():
    row = {
        "boot_epoch": "a" * 32,
        "service_id": "echo",
        "instance_id": "alpha",
        "generation": 1,
        "incarnation": "b" * 32,
        "endpoint": CONFIG.endpoint("alpha"),
        "remaining_seconds": 1.0,
    }

    async def run():
        value = {"boot_epoch": "a" * 32, "service_id": "echo", "instances": [row, row]}
        async with Client(
            CONFIG, transport=httpx.MockTransport(lambda _: response(value))
        ) as client:
            with pytest.raises(DiscoveryError, match="invalid_response"):
                await client.discover()
            value["instances"] = [dict(row, boot_epoch="c" * 32)]
            with pytest.raises(DiscoveryError, match="invalid_response"):
                await client.discover()

    asyncio.run(run())


@pytest.mark.parametrize(
    "status,body",
    [
        (302, {"error": "stale_lease"}),
        (400, {"error": "stale_lease"}),
        (409, {"error": "UNTRUSTED_SECRET_VALUE"}),
        (409, {"error": "stale_lease", "extra": "UNTRUSTED_SECRET_VALUE"}),
        (409, {"error": ["stale_lease"]}),
        (201, {"error": "stale_lease"}),
    ],
)
def test_unknown_or_mismatched_peer_error_is_sanitized(status, body):
    async def run():
        async with Client(
            CONFIG, transport=httpx.MockTransport(lambda _: response(body, status))
        ) as client:
            with pytest.raises(DiscoveryError) as captured:
                await client.health()
            assert captured.value.code == "invalid_response" and captured.value.status == 502
            assert "UNTRUSTED" not in str(captured.value)

    asyncio.run(run())


def test_malformed_peer_json_is_gateway_error_not_request_error():
    async def run():
        transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=Stream([b"not json"])))
        async with Client(CONFIG, transport=transport) as client:
            with pytest.raises(DiscoveryError) as captured:
                await client.health()
            assert (captured.value.code, captured.value.status) == ("invalid_response", 502)

    asyncio.run(run())


def test_health_rejects_more_active_than_lifetime():
    health = {
        "status": "ready",
        "boot_epoch": "a" * 32,
        "active_count": 2,
        "lifetime_count": 1,
        "pid": 1,
    }

    async def run():
        async with Client(
            CONFIG, transport=httpx.MockTransport(lambda _: response(health))
        ) as client:
            with pytest.raises(DiscoveryError, match="invalid_response"):
                await client.health()

    asyncio.run(run())
