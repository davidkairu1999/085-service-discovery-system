"""Observe one registry, two real instances and actual HTTP clients; retain failures."""

import asyncio
import hashlib
import json
import os
import platform
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from leasefinder.client import Client, credential
from leasefinder.models import Configuration, DiscoveryError, Lease, Registration

MAX_RECEIPT = 100_000
MAX_LOG = 50_000


def guarded(path, root, directory=False):
    path = Path(path)
    if path.resolve() != path or path.is_symlink() or not path.is_relative_to(root):
        raise ValueError("redirected output")
    if path.exists():
        info = path.stat()
        if (directory and not stat.S_ISDIR(info.st_mode)) or (
            not directory and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1)
        ):
            raise ValueError("unsafe output type")
    return path


def public(value):
    if isinstance(value, dict):
        return {
            key: (
                hashlib.sha256(item.encode()).hexdigest() if key == "lease_token" else public(item)
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [public(item) for item in value]
    return value


def save(path, root, receipt):
    raw = json.dumps(public(receipt), indent=2, allow_nan=False).encode() + b"\n"
    if len(raw) > MAX_RECEIPT:
        raise ValueError("receipt bound exceeded")
    guarded(path, root)
    descriptor, name = tempfile.mkstemp(prefix=".receipt-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        guarded(path, root)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


class Lab:
    def __init__(self, work, receipt, checkpoint):
        self.work, self.receipt, self.checkpoint = work, receipt, checkpoint
        self.children, self.logs, self.sockets, self.pipes = [], [], {}, []
        self.current, self.lease_reports = {}, {}
        self.clients = []
        self.ports = {}
        try:
            for role in ("registry", "alpha", "beta"):
                listener = socket.socket()
                self.sockets[role] = listener
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                listener.bind(("127.0.0.1", 0))
                listener.listen(32)
                self.ports[role] = listener.getsockname()[1]
        except BaseException:
            for listener in self.sockets.values():
                listener.close()
            raise
        self.configuration = Configuration(
            self.ports["registry"], self.ports["alpha"], self.ports["beta"]
        )

    async def start(self, role):
        if role not in self.sockets:
            listener = socket.socket()
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", self.ports[role]))
            listener.listen(32)
            self.sockets[role] = listener
        listener = self.sockets[role]
        args = [
            sys.executable,
            "-I",
            "-m",
            "leasefinder",
            "registry" if role == "registry" else "instance",
            "--registry-port",
            str(self.ports["registry"]),
            "--alpha-port",
            str(self.ports["alpha"]),
            "--beta-port",
            str(self.ports["beta"]),
            "--fd",
            str(listener.fileno()),
        ]
        inherited = [listener.fileno()]
        read = write = None
        if role != "registry":
            read, write = os.pipe()
            os.set_blocking(read, False)
            self.pipes.extend((read, write))
            inherited.append(write)
            args += ["--instance", role, "--lease-report-fd", str(write)]
        name = f"{self.work.name}-{role}-{len(self.children)}"
        log = guarded(self.work / f"{name}.log", self.work).open("wb")
        self.logs.append(log)
        try:
            process = subprocess.Popen(
                args, cwd=self.work, stdout=log, stderr=log, pass_fds=tuple(inherited)
            )
            self.children.append(process)
            self.current[role] = process
        finally:
            listener.close()
            del self.sockets[role]
            if write is not None:
                os.close(write)
                self.pipes.remove(write)
        observation = {"role": role, "pid": process.pid, "port": self.ports[role]}
        self.receipt.setdefault("processes", []).append(observation)
        self.checkpoint()
        async with Client(self.configuration) as client:
            self.clients.append(client)
            async with asyncio.timeout(10):
                while True:
                    if process.poll() is not None:
                        raise RuntimeError("child exited during readiness")
                    try:
                        if role == "registry":
                            health = (await client.health()).model_dump()
                        else:
                            health = await client._request(
                                "GET", self.configuration.endpoint(role) + "/health"
                            )
                        if health["pid"] == process.pid:
                            observation["ready"] = True
                            break
                    except DiscoveryError:
                        pass
                    await asyncio.sleep(0.03)
        if read is not None:
            raw = bytearray()
            try:
                async with asyncio.timeout(10):
                    while b"\n" not in raw:
                        try:
                            chunk = os.read(read, 2001)
                            if not chunk:
                                raise RuntimeError("lease-report pipe closed without receipt")
                            raw.extend(chunk)
                        except BlockingIOError:
                            pass
                        if len(raw) > 2000:
                            raise RuntimeError("lease-report bound exceeded")
                        await asyncio.sleep(0.03)
                report = json.loads(raw)
                registration = Registration.model_validate(report["registration"])
                lease = Lease.model_validate(report["lease"])
                assert registration.instance_id == role and lease.instance_id == role
                self.lease_reports[role] = report
                observation["first_lease"] = report
            finally:
                os.close(read)
                self.pipes.remove(read)
        self.checkpoint()
        return health

    def stop(self, role, abrupt=False):
        process = self.current[role]
        if process.poll() is None:
            (process.kill if abrupt else process.terminate)()
            try:
                process.wait(timeout=4)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
        return {"role": role, "pid": process.pid, "exit_code": process.returncode, "abrupt": abrupt}

    def close(self):
        errors = []
        for role in reversed(list(self.current)):
            try:
                self.stop(role)
            except Exception as error:
                errors.append(type(error).__name__)
        for listener in self.sockets.values():
            listener.close()
        for descriptor in list(self.pipes):
            try:
                os.close(descriptor)
                self.pipes.remove(descriptor)
            except OSError as error:
                errors.append(type(error).__name__)
        for log in self.logs:
            log.close()
        listeners_closed = True
        for port in self.ports.values():
            with socket.socket() as probe:
                probe.settimeout(0.2)
                listeners_closed &= probe.connect_ex(("127.0.0.1", port)) != 0
        return {
            "owned_processes_exited": all(p.poll() is not None for p in self.children),
            "owned_listeners_closed": listeners_closed,
            "owned_descriptors_closed": not self.pipes
            and all(log.closed for log in self.logs)
            and all(s.fileno() == -1 for s in self.sockets.values()),
            "owned_http_clients_closed": all(client._client is None for client in self.clients),
            "all_cleanup_attempts_succeeded": not errors,
        }


async def wait_for(operation, predicate, seconds=10):
    async with asyncio.timeout(seconds):
        while True:
            value = await operation()
            if predicate(value):
                return value
            await asyncio.sleep(0.05)


async def must_reject(operation, expected):
    try:
        await operation()
    except DiscoveryError as error:
        assert error.code in expected
        return {"status": error.status, "error": error.code}
    raise AssertionError("expected stale or unavailable operation to fail")


async def exercise(lab, receipt, checkpoint):
    await lab.start("registry")
    await lab.start("alpha")
    await lab.start("beta")
    async with Client(lab.configuration) as client:
        lab.clients.append(client)
        initial = await client.discover()
        assert [i.instance_id for i in initial.instances] == ["alpha", "beta"]
        receipt["initial_discovery"] = initial.model_dump()
        receipt["initial_work"] = [
            (await client.request_instance(i)).model_dump() for i in initial.instances
        ]
        assert len({v["pid"] for v in receipt["initial_work"]}) == 2
        assert (await client.request()).instance_id == "alpha"
        receipt["checks"]["real_registration_discovery_and_two_client_requests"] = True
        checkpoint()
        health = await wait_for(
            lambda: client._request("GET", lab.configuration.endpoint("alpha") + "/health"),
            lambda value: value["renewals"] >= 2,
        )
        receipt["heartbeat_observation"] = health
        receipt["checks"]["actual_heartbeat_renewal"] = True
        old = lab.lease_reports["alpha"]
        old_lease = Lease.model_validate(old["lease"])
        old_request = Registration.model_validate(old["registration"])
        # Abrupt stop does not run the instance's graceful deregistration hook.
        receipt["stopped_alpha"] = lab.stop("alpha", abrupt=True)
        stopped_at = time.monotonic()
        before_expiry = await client.discover()
        stale_record = next(i for i in before_expiry.instances if i.instance_id == "alpha")
        receipt["stale_window_request"] = await must_reject(
            lambda: client.request_instance(stale_record), {"endpoint_unavailable"}
        )
        after = await wait_for(
            client.discover,
            lambda value: [i.instance_id for i in value.instances] == ["beta"],
            seconds=5,
        )
        receipt["expiry"] = {
            "observed_seconds_after_stop": round(time.monotonic() - stopped_at, 4),
            "discovery": after.model_dump(),
        }
        receipt["checks"]["interrupted_instance_expires_and_stale_window_fails_honestly"] = True
        checkpoint()
        await lab.start("alpha")
        renewed = await client.discover()
        current = next(i for i in renewed.instances if i.instance_id == "alpha")
        assert (
            current.generation > old_lease.generation
            and current.incarnation != old_lease.incarnation
        )
        receipt["reregistered_work"] = (await client.request_instance(current)).model_dump()
        receipt["stale_operations"] = {
            "heartbeat": await must_reject(
                lambda: client.heartbeat(credential(old_lease)), {"stale_lease"}
            ),
            "deregister": await must_reject(
                lambda: client.deregister(credential(old_lease)), {"stale_lease"}
            ),
            "registration": await must_reject(
                lambda: client.register(old_request), {"stale_registration_attempt"}
            ),
        }
        assert (
            next(
                i for i in (await client.discover()).instances if i.instance_id == "alpha"
            ).generation
            == current.generation
        )
        receipt["checks"]["new_incarnation_and_rejected_stale_operations"] = True
        checkpoint()
        # Stop beta abruptly, then explicitly deregister its still-live current lease.
        beta = Lease.model_validate(lab.lease_reports["beta"]["lease"])
        lab.stop("beta", abrupt=True)
        receipt["explicit_deregistration"] = await client.deregister(credential(beta))
        assert [i.instance_id for i in (await client.discover()).instances] == ["alpha"]
        receipt["checks"]["current_owner_explicit_deregistration"] = True
        await lab.start("beta")
        before_restart = (await client.health()).boot_epoch
        saved = Lease.model_validate(lab.lease_reports["alpha"]["lease"])
        lab.stop("registry", abrupt=True)
        health = await lab.start("registry")
        assert health["boot_epoch"] != before_restart
        receipt["restart"] = {
            "previous_boot_epoch": before_restart,
            "fresh_health": health,
            "old_heartbeat": await must_reject(
                lambda: client.heartbeat(credential(saved)), {"stale_lease"}
            ),
            "old_registration": await must_reject(
                lambda: client.register(old_request), {"stale_boot"}
            ),
        }
        recovered = await wait_for(
            client.discover, lambda value: len(value.instances) == 2, seconds=10
        )
        assert all(i.boot_epoch == health["boot_epoch"] for i in recovered.instances)
        receipt["restart"]["recovered_discovery"] = recovered.model_dump()
        receipt["restart"]["actual_work"] = [
            (await client.request_instance(i)).model_dump() for i in recovered.instances
        ]
        receipt["checks"]["registry_restart_new_epoch_and_live_reregistration"] = True
        checkpoint()


def interrupted(signum, _frame):
    raise InterruptedError(f"owned demonstration interrupted by signal {signum}")


def main():
    root = Path.cwd().resolve()
    scratch = guarded(root / ".scratch", root, True)
    scratch.mkdir(exist_ok=True)
    evidence = Path(os.environ.get("PROJECT100_EVIDENCE_DIR", str(root / "evidence")))
    guarded(evidence, root, True).mkdir(exist_ok=True)
    destination = guarded(evidence / "runtime.json", root)
    receipt = {
        "status": "PENDING",
        "runtime_kind": "one registry and two independent HTTP instances",
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "checks": {},
        "token_handling": "lease_token fields contain SHA256 fingerprints, never bearer tokens",
    }
    save(destination, root, receipt)
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, interrupted)
    started = time.monotonic()
    lab = None
    work = None
    failure = None
    try:
        with tempfile.TemporaryDirectory(prefix="discovery-", dir=scratch) as temporary:
            work = Path(temporary)
            lab = Lab(work, receipt, lambda: save(destination, root, receipt))
            try:
                asyncio.run(exercise(lab, receipt, lab.checkpoint))
                receipt["status"] = "PASS"
            finally:
                for signum in (signal.SIGINT, signal.SIGTERM):
                    signal.signal(signum, signal.SIG_IGN)
                receipt["cleanup"] = lab.close()
                receipt["retained_child_logs"] = []
                for log in lab.logs:
                    source = Path(log.name)
                    with source.open("rb") as stream:
                        content = stream.read(MAX_LOG)
                    retained = guarded(evidence / source.name, root)
                    retained.write_bytes(content)
                    receipt["retained_child_logs"].append(
                        {
                            "name": source.name,
                            "bytes": len(content),
                            "sha256": hashlib.sha256(content).hexdigest(),
                            "truncated": source.stat().st_size > len(content),
                        }
                    )
                save(destination, root, receipt)
    except BaseException as error:
        failure = error
        receipt["status"] = "FAIL"
        receipt["error"] = {
            "type": type(error).__name__,
            "message": getattr(error, "code", type(error).__name__),
        }
    finally:
        receipt.setdefault("cleanup", {})["owned_temporary_state_removed"] = (
            work is None or not work.exists()
        )
        if not receipt["cleanup"] or not all(receipt["cleanup"].values()):
            receipt["status"] = "FAIL"
        receipt["elapsed_seconds"] = round(time.monotonic() - started, 4)
        save(destination, root, receipt)
        print(destination.read_text(), end="")
    if failure is not None or receipt["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
