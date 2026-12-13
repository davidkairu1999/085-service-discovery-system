"""Deterministic state tests use an injected clock, not sleeping services."""

import concurrent.futures
import uuid

import pytest
from pydantic import ValidationError

from leasefinder.client import credential
from leasefinder.models import Configuration, Credential, DiscoveryError, Lease, Registration
from leasefinder.registry import Registry


class Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def config():
    return Configuration(19085, 19086, 19087)


@pytest.fixture
def registry(config, clock):
    return Registry(config, clock)


def request(registry, instance="alpha", **changes):
    value = dict(
        boot_epoch=registry.boot_epoch,
        service_id="echo",
        instance_id=instance,
        endpoint=registry.configuration.endpoint(instance),
        incarnation=uuid.uuid4().hex,
        attempt_id=uuid.uuid4().hex,
    )
    value.update(changes)
    return Registration(**value)


def owner(registry, instance="alpha"):
    value, _ = registry.register(request(registry, instance))
    return credential(Lease(**value))


def test_exact_retry_does_not_extend_or_replace(registry, clock):
    body = request(registry)
    first, created = registry.register(body)
    assert created
    clock.now += 1
    again, created = registry.register(body)
    assert not created and again["remaining_seconds"] == 2
    assert again["lease_token"] == first["lease_token"]
    with pytest.raises(DiscoveryError, match="instance_already_registered"):
        registry.register(request(registry))
    with pytest.raises(DiscoveryError, match="conflicting_registration_attempt"):
        registry.register(body.model_copy(update={"incarnation": uuid.uuid4().hex}))


def test_expiry_boundary_and_no_revival(registry, clock):
    body = request(registry)
    lease, _ = registry.register(body)
    identity = credential(Lease(**lease))
    clock.now += 2.9
    assert registry.heartbeat(identity)["remaining_seconds"] == 3
    clock.now += 3
    assert registry.discover()["instances"] == []
    with pytest.raises(DiscoveryError, match="stale_lease"):
        registry.heartbeat(identity)
    with pytest.raises(DiscoveryError, match="stale_registration_attempt"):
        registry.register(body)
    assert registry.health()["lifetime_count"] == 1


@pytest.mark.parametrize("end", ["expire", "deregister"])
def test_old_operations_cannot_touch_new_owner(registry, clock, end):
    body = request(registry)
    first, _ = registry.register(body)
    previous = credential(Lease(**first))
    if end == "expire":
        clock.now += 3
    else:
        registry.deregister(previous)
    current = owner(registry)
    assert current.generation == 2 and current.lease_token != previous.lease_token
    for operation in (registry.heartbeat, registry.deregister):
        with pytest.raises(DiscoveryError, match="stale_lease"):
            operation(previous)
    with pytest.raises(DiscoveryError, match="stale_registration_attempt"):
        registry.register(body)
    assert registry.discover()["instances"][0]["generation"] == 2


def test_restart_changes_epoch_even_if_generation_restarts(registry, config, clock):
    old_request = request(registry)
    old, _ = registry.register(old_request)
    fresh = Registry(config, clock)
    assert fresh.boot_epoch != registry.boot_epoch
    new = owner(fresh)
    assert new.generation == old["generation"] == 1
    with pytest.raises(DiscoveryError, match="stale_boot"):
        fresh.register(old_request)
    with pytest.raises(DiscoveryError, match="stale_lease"):
        fresh.heartbeat(credential(Lease(**old)))
    assert fresh.health()["active_count"] == 1


def test_capacity_counts_ended_attempts(registry):
    for _ in range(128):
        registry.deregister(owner(registry))
    with pytest.raises(DiscoveryError, match="registration_capacity"):
        owner(registry)
    assert registry.health()["lifetime_count"] == 128
    assert registry.health()["active_count"] == 0


@pytest.mark.parametrize("time", [99.0, float("nan"), float("inf"), True, "101"])
def test_bad_clock_fails_without_mutation(registry, clock, time):
    owner(registry)
    clock.now = time
    with pytest.raises(DiscoveryError, match="invalid_monotonic_clock"):
        registry.discover()
    clock.now = 100
    assert len(registry.discover()["instances"]) == 1


def test_snapshots_cannot_change_store_or_leak_token(registry):
    body = request(registry)
    lease, _ = registry.register(body)
    lease["generation"] = 99
    public = registry.discover()
    assert "lease_token" not in str(public) and "attempt_id" not in str(public)
    public["instances"].clear()
    assert registry.discover()["instances"][0]["generation"] == 1


def test_concurrent_registration_has_one_owner(registry):
    def run(_):
        try:
            return registry.register(request(registry))[1]
        except DiscoveryError as error:
            return error.code

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(run, range(20)))
    assert outcomes.count(True) == 1
    assert outcomes.count("instance_already_registered") == 19
    assert registry.health()["lifetime_count"] == 1


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://localhost:19086",
        "http://127.0.0.1:19086/",
        "http://10.0.0.1:19086",
        "https://127.0.0.1:19086",
    ],
)
def test_only_canonical_authorized_endpoint(registry, endpoint):
    with pytest.raises(DiscoveryError, match="endpoint_not_allowed"):
        registry.register(request(registry, endpoint=endpoint))
    assert registry.health()["lifetime_count"] == 0


@pytest.mark.parametrize("ports", [(True, 2, 3), (1, 1, 2), (0, 2, 3), (65536, 2, 3)])
def test_configuration_rejects_invalid_or_shared_ports(ports):
    with pytest.raises(DiscoveryError):
        Configuration(*ports)


def test_strict_identity_models(registry):
    for changes in (
        {"service_id": "other"},
        {"instance_id": "other"},
        {"attempt_id": "x"},
        {"extra": 1},
    ):
        with pytest.raises(ValidationError):
            request(registry, **changes)
    lease = owner(registry).model_dump()
    with pytest.raises(ValidationError):
        Credential(**{**lease, "generation": True})
