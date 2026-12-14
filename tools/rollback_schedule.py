"""Verify a saved 32 A preparation across one documented schedule recommissioning."""

from __future__ import annotations

import json
import re
import sqlite3
import time
from typing import Any

from ics_proxy_core.engine.ics import unique_object
from ics_proxy_core.engine.ics_writes import PLAN_KEYS, validate_write
from ics_proxy_core.engine.managed_intent import decode_intent, decode_pause_request
from ics_proxy_core.engine.native_bounded import NativeBoundedSpec
from ics_proxy_core.engine.policy import Policy, integer
from ics_proxy_core.engine.store import encoded, fingerprint
from ics_proxy_core.engine.trial_handover_evidence import require_digest
from ics_proxy_core.engine.trial_resources import Baseline
from ics_proxy_core.engine.trial_session import managed_service_mode
from tools.managed_incident import identifier

PREFIX = "schedule_recommission_"
BINDINGS = {"old_spec", "new_spec", "old_plan", "new_plan", "pause"}
COMMISSIONED = BINDINGS | {"state", "previous", "source", "wire", "observed_digest", "at_epoch"}
NATIVE_KEYS = (PLAN_KEYS - {"connectorId"}) | {"ConnectorId", "maxEnergy"}
MIDNIGHT_PLAN = {"startTime": 0, "limitCurrent": 320, "recurring": 127, "stopValue": 360, "maxEnergy": 0}
PREVIOUS = {
    "native_bounded_handover",
    "trial_baseline",
    "managed_current_capability",
    "managed_mode",
    "native_history_policy",
    "native_history_policy_acknowledgement",
}


# An old dashboard can submit a stale revision. Match the hold that the owner actually verified.
def verified_pause(db: sqlite3.Connection, revision: int, at: float) -> bool:
    rows = db.execute(
        "SELECT id,result FROM managed_requests WHERE action='pause' AND state='completed' "
        "AND json_extract(result, '$._pause.revision')=?",
        (revision,),
    ).fetchmany(2)
    if len(rows) != 1:
        return False
    request, body = rows[0]
    result = json.loads(body, object_pairs_hook=unique_object)
    pause = decode_pause_request(request, result)
    return (
        pause is not None
        and pause.revision == revision
        and identifier(request) is not None
        and identifier(pause.hold) is not None
        and (
            pause.local is None
            or db.execute("SELECT 1 FROM transactions WHERE local=? AND stop IS NOT NULL", (pause.local,)).fetchone()
            is not None
        )
        and result.get("pause_verified") is True
        and type(result.get("completed_at")) in (int, float)
        and 0 < result["completed_at"] <= at
    )


# Compare the whole saved baseline and reproduce the exact acknowledged setPlan payload.
# The schedule digests also cover native defaults which are absent from the baseline.
def plan_changed_only(old: dict[str, Any], new: dict[str, Any], wire: str) -> bool:
    baseline = Baseline.parse(old)
    (resource,) = baseline.resources
    plan = resource.body.copy()
    if (
        resource.kind != "plan"
        or resource.identifier != integer(plan["planId"], 1)
        or set(plan) != NATIVE_KEYS
        or encoded({key: plan[key] for key in MIDNIGHT_PLAN}) != encoded(MIDNIGHT_PLAN)
        or not re.fullmatch(r"[A-Za-z0-9_-]{1,20}", plan["idTag"])
    ):
        return False
    plan["startTime"] = 23 * 60 + 30
    expected = old | {"resources": [old["resources"][0] | {"body": plan}]}
    if encoded(new) != encoded(expected):
        return False
    plan["connectorId"] = plan.pop("ConnectorId")
    del plan["maxEnergy"]
    plan["limitCurrent"] /= 10
    plan["stopValue"] = float(plan["stopValue"])
    payload = {"vendorId": "IoCharger", "messageId": "setPlan", "data": encoded(plan)}
    validate_write(payload, Policy(max_current_a=32, allowed_tags=frozenset({plan["idTag"]})))
    expected_wire: str = fingerprint(payload)
    return wire == expected_wire


# Keep the original archive identity. Only the specification in an active retention grant can change.
def history_matches(previous: dict[str, Any], meta: dict[str, Any], old: str, new: str) -> bool:
    policy = "native_history_policy"
    acknowledgement = "native_history_policy_acknowledgement"
    if previous[policy] is None:
        ack = previous[acknowledgement]
        return (
            meta.get(policy) is None
            and encoded(ack) == encoded(meta.get(acknowledgement))
            and (ack is None or (isinstance(ack, dict) and ack["policy"] is None and ack["charging_started"] is False))
        )
    identity = fingerprint(meta["identity"])
    original = fingerprint(previous["native_bounded_handover"]["original_history"])
    if meta.get("native_history_archive_binding") != {"identity": identity, "original": original}:
        return False
    for state, digest in ((previous, old), (meta, new)):
        expected = {
            "version": 1,
            "mode": "archive_missing",
            "identity_digest": identity,
            "original_history_digest": original,
            "spec_digest": digest,
        }
        ack = state[acknowledgement]
        if not (
            encoded(state[policy]) == encoded(expected) == encoded(ack["policy"]) and ack["charging_started"] is False
        ):
            return False
    return True


# Neither capability can inherit authority from the other without the original admission and one exact successor.
def admission_matches(meta: dict[str, Any], change: dict[str, Any]) -> bool:
    previous = change["previous"]
    before = previous["native_bounded_handover"]
    after = meta["native_bounded_handover"]
    old = NativeBoundedSpec.parse(before["spec"])
    new = NativeBoundedSpec.parse(after["spec"])
    generation = integer(before["generation"], 1)
    identity = fingerprint(meta["identity"])
    prior_capability = meta["managed_current_capability"] | {"spec_digest": old.digest}
    return (
        before["stage"] == "admitted"
        and old.original_configuration["Id"] == meta["identity"]
        and fingerprint(old.hardware_identity) == meta["trial_allocation"]["hardware_digest"]
        and old.boot_digest == fingerprint(meta["boot"])
        and change["old_spec"] == old.digest
        and change["new_spec"] == new.digest
        and change["old_plan"] == old.saved_schedule_digest
        and change["new_plan"] == new.saved_schedule_digest
        and old.saved_schedule_digest != new.saved_schedule_digest
        and encoded(old.value() | {"saved_schedule_digest": new.saved_schedule_digest}) == encoded(new.value())
        and encoded(before | {"spec": new.value(), "generation": generation + 1}) == encoded(after)
        and encoded(previous["managed_mode"]) == encoded(managed_service_mode(old))
        and encoded(previous["managed_current_capability"])
        == encoded(meta["managed_current_prepare_intent"]["capability"])
        == encoded(prior_capability)
        and previous["trial_baseline"]["identity_digest"] == identity
        and previous["trial_baseline"]["configuration_digest"] == fingerprint(old.original_configuration)
        and history_matches(previous, meta, old.digest, new.digest)
    )


# Bind the recorded schedule change to the verified Pause, original admission and exact charger plan.
def commissioned(db: sqlite3.Connection, meta: dict[str, Any], change: dict[str, Any]) -> bool:
    if set(change) != COMMISSIONED or set(change["previous"]) != PREVIOUS or change["source"] != "verified_cloud_plan":
        return False
    require_digest(change["observed_digest"])
    at = change["at_epoch"]
    pause = integer(change["pause"], 1, decode_intent(meta["managed_control_intent"]).revision)
    prepared = meta["managed_current_prepare_intent"]["verified_at"]
    return (
        type(at) in (int, float)
        and type(prepared) in (int, float)
        and 0 < prepared <= at <= time.time() + 2
        and verified_pause(db, pause, at)
        and admission_matches(meta, change)
        and plan_changed_only(change["previous"]["trial_baseline"], meta["trial_baseline"], change["wire"])
    )


def backup_preparation_matches(db: sqlite3.Connection, meta: dict[str, Any]) -> bool:
    """Only a completed transition can bridge different prepared and active capabilities."""
    try:
        records = {k.removeprefix(PREFIX): v for k, v in meta.items() if k.startswith(PREFIX)}
        current = meta.get("managed_current_capability")
        if current is None:
            return not records
        if any(identifier(key) is None for key in records):
            return False
        completed = [r for r in records.values() if r["state"] == "commissioned"]
        if not completed:
            prepared = meta["managed_current_prepare_intent"]["capability"]
            return encoded(prepared) == encoded(current) and all(
                r["state"] == "armed" and set(r) == BINDINGS | {"state"} and r["old_spec"] == current["spec_digest"]
                for r in records.values()
            )
        # A prior unsent attempt at the same change can remain alongside its completed retry.
        (change,) = completed
        armed = {"state": "armed", **{k: change[k] for k in BINDINGS}}
        return all(r is change or encoded(r) == encoded(armed) for r in records.values()) and commissioned(
            db, meta, change
        )
    except AttributeError, IndexError, KeyError, OverflowError, TypeError, ValueError:
        return False
