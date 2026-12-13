"""Strict bounded local registry and independently heartbeating instance apps."""

import asyncio
import os
import stat
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from .client import Client, credential
from .models import HEARTBEAT_SECONDS, MAX_BYTES, Credential, DiscoveryError, Registration, decode
from .registry import Registry


async def parsed(request, model):
    if request.headers.get("content-encoding", "identity") != "identity":
        raise DiscoveryError("encoded_request", 415)
    raw = bytearray()
    try:
        async with asyncio.timeout(2):
            async for chunk in request.stream():
                if len(raw) + len(chunk) > MAX_BYTES:
                    raise DiscoveryError("body_too_large", 413)
                raw.extend(chunk)
        return model.model_validate(decode(bytes(raw)))
    except TimeoutError as error:
        raise DiscoveryError("upload_timeout", 408) from error
    except ValidationError as error:
        raise DiscoveryError("invalid_request", 422) from error


def base_app(lifespan=None):
    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.exception_handler(DiscoveryError)
    async def rejected(_request, error):
        return JSONResponse({"error": error.code}, status_code=error.status)

    return app


def registry_app(configuration, *, registry=None):
    store = registry or Registry(configuration)
    app = base_app()
    app.state.registry = store

    @app.get("/health")
    async def health():
        return store.health()

    @app.get("/discover/echo")
    async def discover():
        return store.discover()

    @app.post("/registrations")
    async def register(request: Request):
        lease, created = store.register(await parsed(request, Registration))
        return JSONResponse(lease, status_code=201 if created else 200)

    @app.post("/heartbeats")
    async def heartbeat(request: Request):
        return store.heartbeat(await parsed(request, Credential))

    @app.post("/deregistrations")
    async def deregister(request: Request):
        return store.deregister(await parsed(request, Credential))

    return app


class InstanceRuntime:
    def __init__(self, configuration, instance_id, report_fd=None):
        self.configuration = configuration
        configuration.endpoint(instance_id)
        self.instance_id = instance_id
        self.incarnation = uuid.uuid4().hex
        self.lease = None
        self.membership = "starting"
        self.failures = 0
        self.renewals = 0
        self.client = None
        self.report_fd = report_fd
        if report_fd is not None:
            if report_fd < 3 or not stat.S_ISFIFO(os.fstat(report_fd).st_mode):
                raise DiscoveryError("invalid_report_descriptor", 422)
            os.set_blocking(report_fd, False)

    def health(self):
        return {
            "status": "ready",
            "service_id": "echo",
            "instance_id": self.instance_id,
            "incarnation": self.incarnation,
            "pid": os.getpid(),
            "membership": self.membership,
            "renewals": self.renewals,
            "boot_epoch": self.lease.boot_epoch if self.lease else None,
            "generation": self.lease.generation if self.lease else None,
        }

    def report(self, request):
        if self.report_fd is None:
            return
        import json

        raw = (
            json.dumps(
                {"registration": request.model_dump(), "lease": self.lease.model_dump()}
            ).encode()
            + b"\n"
        )
        try:
            if len(raw) > 2000 or os.write(self.report_fd, raw) != len(raw):
                raise DiscoveryError("report_descriptor_failure", 503)
        finally:
            os.close(self.report_fd)
            self.report_fd = None

    async def step(self):
        if self.lease is not None:
            try:
                self.lease = await self.client.heartbeat(credential(self.lease))
                self.renewals = min(1_000_000, self.renewals + 1)
                self.membership = "registered"
                return
            except DiscoveryError:
                self.lease = None
                raise
        own = await self.client._request(
            "GET", self.configuration.endpoint(self.instance_id) + "/health"
        )
        if (own.get("pid"), own.get("incarnation")) != (os.getpid(), self.incarnation):
            raise DiscoveryError("self_identity_mismatch", 503)
        health = await self.client.health()
        request = Registration(
            boot_epoch=health.boot_epoch,
            service_id="echo",
            instance_id=self.instance_id,
            endpoint=self.configuration.endpoint(self.instance_id),
            incarnation=self.incarnation,
            attempt_id=uuid.uuid4().hex,
        )
        self.lease = await self.client.register(request)
        self.membership = "registered"
        self.report(request)

    async def run(self):
        async with Client(self.configuration) as client:
            self.client = client
            try:
                while self.failures < 12:
                    try:
                        await self.step()
                        self.failures = 0
                    except DiscoveryError:
                        self.membership = "uncertain"
                        self.failures += 1
                    await asyncio.sleep(HEARTBEAT_SECONDS)
                self.membership = "recovery_exhausted"
            finally:
                if self.lease is not None:
                    try:
                        await client.deregister(credential(self.lease))
                    except DiscoveryError:
                        pass
                self.lease = None
                self.client = None
                if self.report_fd is not None:
                    os.close(self.report_fd)
                    self.report_fd = None


def instance_app(configuration, instance_id, *, report_fd=None):
    runtime = InstanceRuntime(configuration, instance_id, report_fd)

    @asynccontextmanager
    async def lifespan(_app):
        task = asyncio.create_task(runtime.run())
        try:
            yield
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    app = base_app(lifespan)
    app.state.runtime = runtime

    @app.get("/health")
    async def health():
        return runtime.health()

    @app.get("/work")
    async def work():
        return {
            "service_id": "echo",
            "instance_id": instance_id,
            "incarnation": runtime.incarnation,
            "message": "Fictional Harbor service response",
            "pid": os.getpid(),
        }

    return app
