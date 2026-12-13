"""Bounded actual HTTP and strict discovery/instance identity validation."""

import asyncio

import httpx
from pydantic import ValidationError

from .models import (
    MAX_BYTES,
    Credential,
    Discovery,
    DiscoveryError,
    Health,
    Lease,
    Work,
    decode,
)


class Client:
    def __init__(self, configuration, *, transport=None, deadline=1.0):
        if type(deadline) not in (float, int) or not 0 < deadline <= 2:
            raise ValueError("deadline must be positive and at most two seconds")
        self.configuration = configuration
        self.transport = transport
        self.deadline = deadline
        self._client = None

    async def __aenter__(self):
        self._client = httpx.AsyncClient(
            transport=self.transport,
            trust_env=False,
            follow_redirects=False,
            timeout=self.deadline,
            headers={"Accept-Encoding": "identity"},
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=0),
        )
        return self

    async def __aexit__(self, *_):
        await self._client.aclose()
        self._client = None

    async def _request(self, method, url, body=None):
        if self._client is None:
            raise DiscoveryError("client_not_open", 503)
        allowed = {
            self.configuration.registry_url + path
            for path in (
                "/health",
                "/registrations",
                "/heartbeats",
                "/deregistrations",
                "/discover/echo",
            )
        } | {
            self.configuration.endpoint(i) + path
            for i in ("alpha", "beta")
            for path in ("/health", "/work")
        }
        if url not in allowed:
            raise DiscoveryError("endpoint_not_allowed", 422)
        try:
            async with asyncio.timeout(self.deadline):
                async with self._client.stream(method, url, json=body) as response:
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise DiscoveryError("encoded_response", 502)
                    raw = bytearray()
                    async for chunk in response.aiter_raw():
                        if len(raw) + len(chunk) > MAX_BYTES:
                            raise DiscoveryError("response_too_large", 502)
                        raw.extend(chunk)
                    try:
                        value = decode(bytes(raw))
                    except DiscoveryError as error:
                        raise DiscoveryError("invalid_response", 502) from error
                    success = (200, 201) if url.endswith("/registrations") else (200,)
                    if response.status_code not in success:
                        known = {
                            "stale_boot": 409,
                            "stale_lease": 409,
                            "conflicting_registration_attempt": 409,
                            "stale_registration_attempt": 409,
                            "instance_already_registered": 409,
                            "registration_capacity": 429,
                            "endpoint_not_allowed": 422,
                            "invalid_request": 422,
                            "invalid_json": 422,
                            "body_too_large": 413,
                            "encoded_request": 415,
                            "upload_timeout": 408,
                            "invalid_monotonic_clock": 503,
                        }
                        code = value.get("error")
                        if (
                            set(value) != {"error"}
                            or not isinstance(code, str)
                            or known.get(code) != response.status_code
                        ):
                            raise DiscoveryError("invalid_response", 502)
                        raise DiscoveryError(code, response.status_code)
                    return value
        except (httpx.HTTPError, TimeoutError) as error:
            raise DiscoveryError("endpoint_unavailable", 503) from error

    @staticmethod
    def _validate(model, value):
        try:
            return model.model_validate(value)
        except ValidationError as error:
            raise DiscoveryError("invalid_response", 502) from error

    async def health(self):
        return self._validate(
            Health, await self._request("GET", self.configuration.registry_url + "/health")
        )

    async def register(self, request):
        self.configuration.validate_endpoint(request.instance_id, request.endpoint)
        lease = self._validate(
            Lease,
            await self._request(
                "POST", self.configuration.registry_url + "/registrations", request.model_dump()
            ),
        )
        for key, value in request.model_dump().items():
            if getattr(lease, key) != value:
                raise DiscoveryError("registration_identity_mismatch", 502)
        return lease

    async def heartbeat(self, credential):
        lease = self._validate(
            Lease,
            await self._request(
                "POST", self.configuration.registry_url + "/heartbeats", credential.model_dump()
            ),
        )
        if any(getattr(lease, key) != value for key, value in credential.model_dump().items()):
            raise DiscoveryError("heartbeat_identity_mismatch", 502)
        self.configuration.validate_endpoint(lease.instance_id, lease.endpoint)
        return lease

    async def deregister(self, credential):
        result = await self._request(
            "POST", self.configuration.registry_url + "/deregistrations", credential.model_dump()
        )
        if result != {"status": "deregistered", "generation": credential.generation}:
            raise DiscoveryError("invalid_response", 502)
        return result

    async def discover(self):
        result = self._validate(
            Discovery,
            await self._request("GET", self.configuration.registry_url + "/discover/echo"),
        )
        ids = [record.instance_id for record in result.instances]
        if ids != sorted(set(ids)):
            raise DiscoveryError("invalid_response", 502)
        for record in result.instances:
            self.configuration.validate_endpoint(record.instance_id, record.endpoint)
            if record.boot_epoch != result.boot_epoch:
                raise DiscoveryError("invalid_response", 502)
        return result

    async def request_instance(self, record):
        self.configuration.validate_endpoint(record.instance_id, record.endpoint)
        value = self._validate(Work, await self._request("GET", record.endpoint + "/work"))
        if (value.service_id, value.instance_id, value.incarnation) != (
            record.service_id,
            record.instance_id,
            record.incarnation,
        ):
            raise DiscoveryError("instance_identity_mismatch", 502)
        return value

    async def request(self):
        result = await self.discover()
        if not result.instances:
            raise DiscoveryError("no_instances", 503)
        return await self.request_instance(result.instances[0])


def credential(lease):
    return Credential.model_validate({key: getattr(lease, key) for key in Credential.model_fields})
