"""Fixed identities and strict wire contracts."""

import json
import math
from dataclasses import dataclass
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

UUID = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{32}$")]
Instance = Literal["alpha", "beta"]
Generation = Annotated[int, Field(strict=True, ge=1, le=128)]
LEASE_SECONDS = 3.0
HEARTBEAT_SECONDS = 0.5
MAX_ATTEMPTS = 128
MAX_BYTES = 4096


class DiscoveryError(Exception):
    def __init__(self, code, status=409):
        self.code = code
        self.status = status
        super().__init__(code)


class Wire(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class Registration(Wire):
    boot_epoch: UUID
    service_id: Literal["echo"]
    instance_id: Instance
    endpoint: Annotated[str, StringConstraints(max_length=40)]
    incarnation: UUID
    attempt_id: UUID


class Credential(Wire):
    boot_epoch: UUID
    service_id: Literal["echo"]
    instance_id: Instance
    generation: Generation
    lease_token: UUID


class Lease(Credential):
    remaining_seconds: Annotated[float, Field(ge=0, le=LEASE_SECONDS, allow_inf_nan=False)]
    incarnation: UUID
    attempt_id: UUID
    endpoint: Annotated[str, StringConstraints(max_length=40)]


class Endpoint(Wire):
    boot_epoch: UUID
    service_id: Literal["echo"]
    instance_id: Instance
    generation: Generation
    incarnation: UUID
    endpoint: Annotated[str, StringConstraints(max_length=40)]
    remaining_seconds: Annotated[float, Field(gt=0, le=LEASE_SECONDS, allow_inf_nan=False)]


class Discovery(Wire):
    boot_epoch: UUID
    service_id: Literal["echo"]
    instances: Annotated[list[Endpoint], Field(max_length=2)]


class Health(Wire):
    status: Literal["ready"]
    boot_epoch: UUID
    active_count: Annotated[int, Field(strict=True, ge=0, le=2)]
    lifetime_count: Annotated[int, Field(strict=True, ge=0, le=MAX_ATTEMPTS)]
    pid: Annotated[int, Field(strict=True, gt=0)]

    @model_validator(mode="after")
    def coherent_counts(self):
        if self.active_count > self.lifetime_count:
            raise ValueError("active count exceeds lifetime registrations")
        return self


class Work(Wire):
    service_id: Literal["echo"]
    instance_id: Instance
    incarnation: UUID
    message: Literal["Fictional Harbor service response"]
    pid: Annotated[int, Field(strict=True, gt=0)]


@dataclass(frozen=True)
class Configuration:
    registry_port: int
    alpha_port: int
    beta_port: int

    def __post_init__(self):
        ports = (self.registry_port, self.alpha_port, self.beta_port)
        if any(type(p) is not int or not 1 <= p <= 65535 for p in ports) or len(set(ports)) != 3:
            raise DiscoveryError("invalid_owned_ports", 422)

    @property
    def registry_url(self):
        return f"http://127.0.0.1:{self.registry_port}"

    def endpoint(self, instance):
        if instance not in ("alpha", "beta"):
            raise DiscoveryError("unknown_instance", 422)
        port = self.alpha_port if instance == "alpha" else self.beta_port
        return f"http://127.0.0.1:{port}"

    def validate_endpoint(self, instance, endpoint):
        if endpoint != self.endpoint(instance):
            raise DiscoveryError("endpoint_not_allowed", 422)


def decode(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate key")
            result[key] = value
        return result

    def finite(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("nonfinite JSON")
        return number

    def reject(_):
        raise ValueError("nonfinite JSON")

    if len(raw) > MAX_BYTES:
        raise DiscoveryError("body_too_large", 413)
    try:
        value = json.loads(raw, object_pairs_hook=pairs, parse_constant=reject, parse_float=finite)
        if not isinstance(value, dict):
            raise ValueError("object required")
        return value
    except (ValueError, UnicodeError, RecursionError) as error:
        raise DiscoveryError("invalid_json", 422) from error
