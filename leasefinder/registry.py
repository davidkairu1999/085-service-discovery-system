"""One lock and one monotonic sample for each volatile registry operation."""

import math
import os
import threading
import time
import uuid

from .models import LEASE_SECONDS, MAX_ATTEMPTS, DiscoveryError


class Registry:
    def __init__(self, configuration, clock=time.monotonic):
        self.configuration = configuration
        self.clock = clock
        self.boot_epoch = uuid.uuid4().hex
        self._lock = threading.RLock()
        self._last_time = None
        self._attempts = {}
        self._active = {}

    def _now(self):
        now = self.clock()
        if (
            type(now) not in (float, int)
            or not math.isfinite(now)
            or (self._last_time is not None and now < self._last_time)
        ):
            raise DiscoveryError("invalid_monotonic_clock", 503)
        self._last_time = now
        for instance, record in list(self._active.items()):
            if now >= record["expires"]:
                record["ended"] = True
                del self._active[instance]
        return now

    def _lease(self, record, now):
        request = record["request"]
        return {
            "boot_epoch": self.boot_epoch,
            "service_id": "echo",
            "instance_id": request["instance_id"],
            "generation": record["generation"],
            "lease_token": record["token"],
            "incarnation": request["incarnation"],
            "attempt_id": request["attempt_id"],
            "endpoint": request["endpoint"],
            "remaining_seconds": float(max(0, record["expires"] - now)),
        }

    def register(self, request):
        with self._lock:
            now = self._now()
            payload = request.model_dump()
            if request.boot_epoch != self.boot_epoch:
                raise DiscoveryError("stale_boot")
            self.configuration.validate_endpoint(request.instance_id, request.endpoint)
            prior = self._attempts.get(request.attempt_id)
            if prior:
                if prior["request"] != payload:
                    raise DiscoveryError("conflicting_registration_attempt")
                if prior["ended"]:
                    raise DiscoveryError("stale_registration_attempt")
                return self._lease(prior, now), False
            if request.instance_id in self._active:
                raise DiscoveryError("instance_already_registered")
            if len(self._attempts) >= MAX_ATTEMPTS:
                raise DiscoveryError("registration_capacity", 429)
            record = {
                "request": payload,
                "generation": len(self._attempts) + 1,
                "token": uuid.uuid4().hex,
                "expires": now + LEASE_SECONDS,
                "ended": False,
            }
            self._attempts[request.attempt_id] = record
            self._active[request.instance_id] = record
            return self._lease(record, now), True

    def _match(self, identity):
        record = self._active.get(identity.instance_id)
        if (
            identity.boot_epoch != self.boot_epoch
            or not record
            or identity.generation != record["generation"]
            or identity.lease_token != record["token"]
        ):
            raise DiscoveryError("stale_lease")
        return record

    def heartbeat(self, identity):
        with self._lock:
            now = self._now()
            record = self._match(identity)
            record["expires"] = now + LEASE_SECONDS
            return self._lease(record, now)

    def deregister(self, identity):
        with self._lock:
            self._now()
            record = self._match(identity)
            record["ended"] = True
            del self._active[identity.instance_id]
            return {"status": "deregistered", "generation": identity.generation}

    def discover(self):
        with self._lock:
            now = self._now()
            records = []
            for instance in sorted(self._active):
                value = self._lease(self._active[instance], now)
                del value["lease_token"]
                del value["attempt_id"]
                records.append(value)
            return {"boot_epoch": self.boot_epoch, "service_id": "echo", "instances": records}

    def health(self):
        with self._lock:
            self._now()
            return {
                "status": "ready",
                "boot_epoch": self.boot_epoch,
                "active_count": len(self._active),
                "lifetime_count": len(self._attempts),
                "pid": os.getpid(),
            }
