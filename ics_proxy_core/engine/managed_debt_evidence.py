"""Strict private operator statements identifying one debt and independent evidence of its settled outcome."""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from typing import Any, Self

from .security import SecurityError


# Bound the exact JSON number before arithmetic so even oversized integers fail as invalid evidence.
def valid_verification_time(value: object, *, now: float, recent: bool) -> bool:
    if type(value) is not int and type(value) is not float:
        return False
    return 0 < value <= now + 2 and (not recent or now - value <= 3600)


@dataclass(frozen=True)
class DebtAttestation:
    """The evidence digest binds an operator decision; it does not itself prove the remote command's outcome."""

    identity_digest: str
    spec_digest: str
    candidate_digest: str
    evidence_sha256: str
    verified_at_epoch: float

    # Exact types and recent independent verification prevent accepting partial or accidentally reused statements.
    @classmethod
    def parse(cls, value: Any, *, recent: bool = True) -> Self:
        if not isinstance(value, dict) or set(value) != set(cls.__dataclass_fields__):
            raise SecurityError("operator debt evidence has an invalid shape")
        for key, item in value.items():
            if key.endswith("digest") or key == "evidence_sha256":
                if not isinstance(item, str) or re.fullmatch(r"[a-f0-9]{64}", item) is None:
                    raise SecurityError("operator debt evidence has an invalid digest")
        at = value["verified_at_epoch"]
        if not valid_verification_time(at, now=time.time(), recent=recent):
            raise SecurityError("operator debt evidence needs recent independent verification")
        for key in (
            "command_quiescent",
            "command_session_independently_verified",
            "cloud_start_accepted",
            "original_state_independently_verified",
            "command_no_longer_pending",
            "cloud_stop_independently_verified",
            "fault_origin_independently_verified",
            "cloud_start_not_accepted",
        ):
            if key in value and value[key] is not True:
                raise SecurityError(
                    "operator must independently establish that this exact command cannot execute later"
                )
        for key in ("mutation_token", "request_id", "grant_token"):
            if key in value and (not isinstance(value[key], str) or re.fullmatch(r"[a-f0-9]{32}", value[key]) is None):
                raise SecurityError("operator evidence has an invalid command identity")
        for key in ("observation_token", "delivery_token", "stop_delivery_token"):
            if key in value and (
                not isinstance(value[key], str) or re.fullmatch(r"e-[a-f0-9]{32}", value[key]) is None
            ):
                raise SecurityError("operator evidence has an invalid report identity")
        for key in ("local_transaction_id", "vendor_transaction_id"):
            if key in value and (type(value[key]) is not int or not 0 <= value[key] < 2**53):
                raise SecurityError("operator evidence has an invalid transaction identity")
        if "action" in value and (not isinstance(value["action"], str) or not 1 <= len(value["action"]) <= 80):
            raise SecurityError("operator evidence has an invalid action")
        return cls(**value)


@dataclass(frozen=True)
class VendorWriteAttestation(DebtAttestation):
    """Independently establish the named vendor write is settled and original resources are intact."""

    mutation_token: str
    action: str
    payload_digest: str
    command_quiescent: bool
    original_state_independently_verified: bool


@dataclass(frozen=True)
class VendorStartMappingAttestation(DebtAttestation):
    """Independently settle one exact vendor command and identify its cloud-accepted closed lifecycle."""

    mutation_token: str
    action: str
    payload_digest: str
    local_transaction_id: int
    vendor_transaction_id: int
    delivery_token: str
    stop_delivery_token: str
    start_digest: str
    stop_digest: str
    command_quiescent: bool
    original_state_independently_verified: bool
    command_session_independently_verified: bool
    cloud_start_accepted: bool


@dataclass(frozen=True)
class LocalStartAttestation(DebtAttestation):
    """Independent proof that this particular accepted owner Start is consumed or cancelled, never session counting."""

    request_id: str
    request_digest: str
    state_digest: str
    receipt_digest: str
    command_no_longer_pending: bool


@dataclass(frozen=True)
class ObservationAttestation(DebtAttestation):
    """Identify exactly the legacy rejected routine report to retire; no command uncertainty is waived."""

    observation_token: str
    action: str
    payload_digest: str


@dataclass(frozen=True)
class VendorStartAttestation(DebtAttestation):
    """Independent settlement of the exact accepted cloud command, never inferred from expiry or zero."""

    mutation_token: str
    action: str
    payload_digest: str
    grant_token: str
    grant_digest: str
    command_no_longer_pending: bool
    original_state_independently_verified: bool


@dataclass(frozen=True)
class StopDeliveryAttestation(DebtAttestation):
    """Exact independently verified cloud Stop outcome permits retry, never an invented wire acknowledgment."""

    delivery_token: str
    local_transaction_id: int
    vendor_transaction_id: int
    payload_digest: str
    start_digest: str
    stop_digest: str
    reply_digest: str
    fault_digest: str
    cloud_stop_independently_verified: bool
    fault_origin_independently_verified: bool
    original_state_independently_verified: bool


@dataclass(frozen=True)
class StartDeliveryAttestation(DebtAttestation):
    """Independent nonacceptance permits a bounded retry of the original closed Start and its genuine Stop."""

    delivery_token: str
    local_transaction_id: int
    payload_digest: str
    start_digest: str
    stop_digest: str
    reply_digest: str
    fault_digest: str
    cloud_start_not_accepted: bool
    fault_origin_independently_verified: bool
    original_state_independently_verified: bool


@dataclass(frozen=True)
class StorageFaultAttestation(DebtAttestation):
    """The operator independently establishes the old latch's cause and absence of commands that can execute later."""

    fault_digest: str
    diagnostic_digest: str
    command_quiescent: bool
    fault_origin_independently_verified: bool
    original_state_independently_verified: bool


ATTESTATIONS: dict[str, type[DebtAttestation]] = {
    "vendor-write": VendorWriteAttestation,
    "vendor-start-mapping": VendorStartMappingAttestation,
    "local-start": LocalStartAttestation,
    "observation": ObservationAttestation,
    "vendor-start": VendorStartAttestation,
    "stop-delivery": StopDeliveryAttestation,
    "stop-fault": StopDeliveryAttestation,
    "start-delivery": StartDeliveryAttestation,
    "storage-fault": StorageFaultAttestation,
}
