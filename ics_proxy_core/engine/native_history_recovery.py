# Modified for the standalone iCS proxy repository.
"""Explicit offline reconciliation of a historical-retention fault, retaining zero and every other guard."""

from __future__ import annotations

import json
import math
import time
from typing import Any

from ..constants import HUB_PROFILE_ID
from .control_state import ControlState
from .events import OBSERVATION_ACTIONS, validate_observation
from .managed_current import managed_current_ceiling
from .managed_debt_recovery import vendor_history_recovery_scope
from .managed_intent import (
    ControlIntent,
    decode_intent,
    decode_pause_request,
    read_pause_claim,
    unfinished_owner_requests,
    verified_pause_after,
    write_intent,
)
from .managed_native_repair import retire_history_omission_revocations
from .managed_recovery_zero import require_paused_owned_zero
from .native_bounded import NativeBoundedSpec
from .native_history import (
    ORIGINAL_HISTORY_OMISSION,
    STARTUP_HISTORY_OMISSION,
    MissingOriginalHistoryError,
    NativeHistoryArchive,
    audit_history,
    history_policy,
    inspect_history,
)
from .native_start_attempts import split_attempts
from .stop_settlement import (
    STOP_SESSION,
    StopRejections,
    settle_saved_stop_rejections,
    stop_completion_fields,
    stop_rejections,
)
from .store import Journal, RecoveryRequiredError, fingerprint
from .trial_handover_evidence import HandoverEvidence
from .trial_resources import ResourceBook

HISTORY_ACK = "native_history_policy_acknowledgement"

# These texts identify records written before the failure digest and source were available.
_LEGACY_HISTORY_REFUSAL = "native bounded handover must preserve every original history record"
_LEGACY_START_ATTEMPT_REFUSAL = "complete connected-handover native evidence is required"


# Leave deliverable observations and exact mapped Stops with the normal FIFO delivery owner.
def _queued_history_reports(journal: Journal) -> bool:
    rows = journal.db.execute(
        "SELECT q.action,q.payload,q.local,q.state,t.stop,t.vendor FROM outbox q "
        "LEFT JOIN transactions t ON t.local=q.local ORDER BY q.seq"
    )
    for row in rows:
        action, local = row["action"], row["local"]
        if row["state"] != "queued" or (local is not None and (row["stop"] is None or row["vendor"] is None)):
            return False
        if action == "StopTransaction":
            if local is None or row["payload"] != row["stop"]:
                return False
            continue
        if action not in OBSERVATION_ACTIONS:
            return False
        try:
            payload = json.loads(row["payload"])
            if not isinstance(payload, dict):
                return False
            if (payload.get("transactionId") if action == "MeterValues" else None) != local:
                return False
            # Previously accepted receipts retain their original protocol shape during recovery.
            validate_observation(action, payload, journal, check_protocol_choices=False)
        except ValueError, RecoveryRequiredError:
            return False
    return True


# A history repair owns only history, so its latch must leave unrelated pending work to its existing owner.
def history_recovery_idle(
    journal: Journal,
    *,
    check_owner_requests: bool = True,
    retain_queued_reports: bool = False,
    allow_closed_stop_receipts: bool = False,
) -> bool:
    grant = journal.get("vendor_start_grant")
    return not (
        journal.get("uncertain_vendor_command")
        or grant
        and grant.get("local") is None
        or journal.active() is not None
        or (
            not _queued_history_reports(journal)
            if retain_queued_reports
            else journal.db.execute("SELECT 1 FROM outbox LIMIT 1").fetchone()
        )
        or journal.db.execute("SELECT 1 FROM mutations WHERE state!='confirmed' LIMIT 1").fetchone()
        or check_owner_requests
        and journal.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='managed_requests'").fetchone()
        and _unrelated_history_requests(journal, allow_closed_stop_receipts)
    )


# The original closed Stop may await evidence, while unrelated unfinished work still blocks a repair.
def _unrelated_history_requests(journal: Journal, allow_closed_stop_receipts: bool) -> bool:
    closed: set[str] = set()
    if allow_closed_stop_receipts:
        rejections = stop_rejections(journal)
        closed = {
            row[0]
            for row in journal.db.execute(
                f"{rejections.prefix}SELECT id FROM managed_requests WHERE {rejections.closed_receipts}",
                (*rejections.bindings, STOP_SESSION),
            )
        }
    return any(row["id"] not in closed for row in unfinished_owner_requests(journal, include_pause=True))


# Project already verified closure inside the caller's history transaction.
def _complete_history_stops(journal: Journal, rejections: StopRejections) -> None:
    where, bindings = rejections.closed_receipts, (STOP_SESSION,)
    fields, accepted = stop_completion_fields(journal, rejections, where, bindings)
    journal.db.execute(
        f"{rejections.prefix}UPDATE managed_requests SET {fields} WHERE {where}",
        (*rejections.bindings, *accepted, *bindings),
    )


# History repair can retain the current Pause receipt for its owner to finish once normal audits resume.
def _history_pause_is_only_pending_request(journal: Journal) -> bool:
    rows = unfinished_owner_requests(journal, include_pause=True)
    if not rows:
        return True
    if len(rows) != 1 or rows[0]["action"] != "pause" or rows[0]["state"] not in ("accepted", "uncertain"):
        return False
    pause = decode_pause_request(rows[0]["id"], json.loads(rows[0]["result"]))
    intent = decode_intent(journal.get("managed_control_intent"))
    return (
        pause is not None
        and pause.revision == intent.revision
        and read_pause_claim(journal).owns(intent, pause.hold)
        and journal.outcomes.stop_report_closed(pause.local)
    )


# An unsuccessful timed test keeps its original uncertain reply after its effect has been physically stopped.
def _superseded_tests(journal: Journal, revision: int, fault_at: float) -> list[dict[str, str]]:
    proofs = []
    rows = journal.db.execute(
        "SELECT rowid,* FROM managed_requests WHERE state IN ('accepted','running','uncertain') ORDER BY rowid"
    )
    for row in rows:
        if (
            row["action"] != "start_test"
            or row["state"] != "uncertain"
            or json.loads(row["result"]) != {"classification": "start_not_confirmed"}
            or journal.get("managed_test_charge", {}).get("id") == row["id"]
            or not 0 <= row["revision"] < revision
        ):
            raise RecoveryRequiredError("a management request still needs reconciliation")
        pauses = journal.db.execute(
            "SELECT id,revision,result FROM managed_requests WHERE action='pause' AND state='completed' "
            "AND rowid>? ORDER BY rowid",
            (row["rowid"],),
        )
        for pause in pauses:
            if verified_pause_after(
                json.loads(pause["result"]), row["revision"], pause["revision"], revision, fault_at
            ):
                proofs.append({"request_id": row["id"], "verified_pause_id": pause["id"]})
                break
        else:
            raise RecoveryRequiredError("unconfirmed timed start has no subsequent verified Pause")
    return proofs


# The caller owns the exclusive journal lock after stopping the service; this function has no charger writer.
def acknowledge_history_policy(
    journal: Journal, book: ResourceBook, spec: NativeBoundedSpec, native: HandoverEvidence
) -> dict[str, Any]:
    fault, failure = journal.fault.read({}), journal.get("managed_native_failure", {})
    owns_fault = matches_history_fault(fault, failure)
    receipt = journal.get(HISTORY_ACK, {})
    if receipt.get("vendor_recovery") and journal.get("native_history_policy") is not None:
        require_paused_owned_zero(journal, book, spec, native)
        inspect_history(journal, spec.digest, list(native.history), False)
        return {**receipt["summary"], "already_recorded": True, "fault_cleared": False, "charging_started": False}
    if not owns_fault or not history_recovery_idle(journal, check_owner_requests=False, retain_queued_reports=True):
        retire_fault = (
            owns_fault
            and failure.get("source") in (ORIGINAL_HISTORY_OMISSION, STARTUP_HISTORY_OMISSION)
            and fault.get("native_failure_digest") == fingerprint(failure)
        )
        with journal.atomic():
            revocations = retire_history_omission_revocations(journal, fault)
            if owns_fault:
                settle_saved_stop_rejections(journal)
            rejections = stop_rejections(journal)
            closed_stops = (
                journal.db.execute("SELECT 1 FROM sqlite_master WHERE name='managed_requests'").fetchone()
                and journal.db.execute(
                    f"{rejections.prefix}SELECT 1 FROM managed_requests WHERE {rejections.closed_receipts} LIMIT 1",
                    (*rejections.bindings, STOP_SESSION),
                ).fetchone()
            )
            if closed_stops:
                require_paused_owned_zero(journal, book, spec, native)
                _complete_history_stops(journal, rejections)
            scope = vendor_history_recovery_scope(journal, spec, retiring_history_fault=retire_fault)
            if scope is not None:
                if revocations:
                    scope["history_revocations"] = revocations
                return acknowledge_history_with_vendor_debt(journal, book, spec, native, scope, retire_fault)
            if revocations or closed_stops:
                raise RecoveryRequiredError("no matching vendor recovery owns the historical refusal")
    return _reconcile(journal, book, spec, native, attempts=False)


# Require an independent current omission and the same paused original zero used by vendor recovery.
def acknowledge_history_with_vendor_debt(
    journal: Journal,
    book: ResourceBook,
    spec: NativeBoundedSpec,
    native: HandoverEvidence,
    scope: dict[str, Any],
    retire_fault: bool,
) -> dict[str, Any]:
    require_paused_owned_zero(journal, book, spec, native)
    current = list(native.history)
    try:
        inspect_history(journal, spec.digest, current, False)
    except MissingOriginalHistoryError:
        summary = record_history_policy(journal, history_policy(journal, spec.digest), current, vendor_recovery=scope)
    else:
        raise RecoveryRequiredError("no missing original historical records were independently observed")
    if retire_fault:
        journal.fault.clear()
    return {**summary, "fault_cleared": retire_fault, "charging_started": False}


# The receipt binds independent history evidence without settling any command the operator still owns.
def record_history_policy(
    journal: Journal,
    policy: dict[str, Any] | None,
    current: list[dict[str, Any]],
    *,
    vendor_recovery: dict[str, Any] | None = None,
) -> dict[str, int]:
    original = journal.get("native_bounded_handover")["original_history"]
    summary = NativeHistoryArchive(journal).observe(original, current, allow_missing=policy is not None)
    if policy is not None:
        if not (summary["missing_records"] or summary.get("missing_attempts")):
            raise RecoveryRequiredError("no missing historical records were independently observed")
        journal.put("native_history_policy", policy)
    journal.put(
        HISTORY_ACK,
        {
            "policy": policy,
            "prior_fault": journal.fault.read({}),
            "prior_failure": journal.get("managed_native_failure", {}),
            "at_epoch": time.time(),
            "native_digest": fingerprint(current),
            "summary": summary,
            "charging_started": False,
            **({"vendor_recovery": vendor_recovery} if vendor_recovery is not None else {}),
        },
    )
    return summary


# Identify the particular native refusal whose own latch the offline tool is allowed to retire.
def matches_history_fault(fault: dict[str, Any], failure: dict[str, Any], *, attempts: bool = False) -> bool:
    detail = failure.get("detail")
    if "native_failure_digest" in fault:
        # The scheduled-attempt parser repair applies only to legacy faults. Require exact source for current faults.
        if attempts or failure.get("source") not in (
            ORIGINAL_HISTORY_OMISSION,
            STARTUP_HISTORY_OMISSION,
        ):
            return False
        if fault["native_failure_digest"] != fingerprint(failure):
            return False
    elif "source" in failure or detail != (_LEGACY_START_ATTEMPT_REFUSAL if attempts else _LEGACY_HISTORY_REFUSAL):
        return False
    return (
        fault.get("classification") == "native_authority_or_preservation_failed"
        and failure.get("type") == "SecurityError"
        and isinstance(detail, str)
        and 0 < len(detail) <= 1024
        and type(fault.get("at_epoch")) in (int, float)
        and type(failure.get("at_epoch")) in (int, float)
        and math.isfinite(fault["at_epoch"])
        and math.isfinite(failure["at_epoch"])
        and failure["at_epoch"] <= fault["at_epoch"]
        and ("native_failure_digest" in fault or fault["at_epoch"] - failure["at_epoch"] <= 2)
    )


# Repair the parser fault under the installed capability and preserve the existing archive policy.
def acknowledge_start_attempts(
    journal: Journal,
    book: ResourceBook,
    spec: NativeBoundedSpec,
    native: HandoverEvidence,
    *,
    confirmed_attempt: tuple[str, str] | None = None,
) -> dict[str, Any]:
    return _reconcile(journal, book, spec, native, attempts=True, confirmed_attempt=confirmed_attempt)


# Identify the exact unmatched Start that an operator may inspect before acknowledging it.
def inspect_start_attempts(
    journal: Journal, book: ResourceBook, spec: NativeBoundedSpec, native: HandoverEvidence
) -> dict[str, Any]:
    return _reconcile(journal, book, spec, native, attempts=True, inspect_attempts=True)


# Both operator actions verify the existing owned zero before atomically recording what cleared the fault.
def _reconcile(
    journal: Journal,
    book: ResourceBook,
    spec: NativeBoundedSpec,
    native: HandoverEvidence,
    *,
    attempts: bool,
    confirmed_attempt: tuple[str, str] | None = None,
    inspect_attempts: bool = False,
) -> dict[str, Any]:
    fault, failure = journal.fault.read({}), journal.get("managed_native_failure", {})
    policy = history_policy(journal, spec.digest)
    binding = native.physical.configuration_digest
    if managed_current_ceiling(journal, spec) == 32:
        spec.require_managed(native, journal.identity, closed=True, allow_unplugged=True)
        binding = fingerprint(native.configuration | {"AmpLmt": "6"})
    else:
        spec.require(native, journal.identity, "trial", closed=True, allow_unplugged=True)
    if (
        not matches_history_fault(fault, failure, attempts=attempts)
        or not journal.phase.read().held
        or journal.get("native_bounded_handover", {}).get("stage") != "admitted"
        or journal.get("trial_preservation_fault")
        or journal.get("trial_inventory_fault")
        or journal.get("trial_binding", {}).get("configuration_digest") != binding
        or not history_recovery_idle(journal, check_owner_requests=False, retain_queued_reports=not attempts)
    ):
        raise RecoveryRequiredError("history reconciliation requires the matching native fault and a settled journal")
    spec.require_boot(journal.get("boot"))
    control = journal.get("control", {})
    if not ControlState(control).local_hold or control.get("start_pending"):
        raise RecoveryRequiredError("history acknowledgement requires the existing inhibited zero hold")
    with journal.atomic():
        present = book.owned_present(native.physical)
        receipt = journal.db.execute(
            "SELECT state,confirmed FROM trial_resources WHERE key=?", ("profile:" + str(HUB_PROFILE_ID),)
        ).fetchone()
        station = [resource for resource in present if resource.identifier == HUB_PROFILE_ID]
        if not book.confirmed_station_zero(station, receipt):
            raise RecoveryRequiredError("history acknowledgement requires actual confirmed owned zero")
        if attempts:
            numbered, unassigned = split_attempts(list(native.history))
            plans = {r.body.get("idTag") for r in native.physical.resources if r.kind == "plan"}
            intent = journal.get("managed_control_intent", {})
            # The older parser could only fail on attempts it had never successfully audited.
            NativeHistoryArchive(journal)
            archived_names = {
                json.loads(r[0])["filename"] for r in journal.db.execute("SELECT body FROM native_start_attempts")
            }
            candidates = {
                fingerprint(row): row
                for row in unassigned.values()
                if row["idTagStart"] in plans and row["filename"] not in archived_names
            }
            fault_digest = fingerprint({"fault": fault, "failure": failure})
            if confirmed_attempt is None:
                matched = len(candidates) == 1 and any(
                    0 <= failure["at_epoch"] - row["startTime"] <= 30 for row in candidates.values()
                )
            else:
                matched = confirmed_attempt[0] == fault_digest and confirmed_attempt[1] in candidates
            if (
                journal.get("native_history_policy") != policy
                or journal.get("native_start_attempt_recovery") is not None
                or journal.get("vendor_start_grant")
                or journal.get("managed_current_prepare_intent", {}).get("stage") not in (None, "complete")
                or journal.current_change.read().state not in (None, "completed")
                or journal.get("managed_test_charge", {}).get("state") not in (None, "completed")
                or not isinstance(intent, dict)
                or set(intent) != {"mode", "revision"}
                or intent.get("mode") not in ("app", "paused")
                or type(intent.get("revision")) is not int
                or not 0 <= intent["revision"] < 2**53 - 1
                or journal.has_unsettled_sessions()
                or (not inspect_attempts and not matched)
            ):
                raise RecoveryRequiredError("the fault does not match a reconciled scheduled start attempt")
            known = {r[0] for r in journal.db.execute("SELECT digest FROM native_history_records")}
            if any(fingerprint(row) not in known for row in numbered):
                raise RecoveryRequiredError("unexpected numbered history needs reconciliation")
            superseded = _superseded_tests(journal, intent["revision"], fault["at_epoch"])
            journal.require_allocation()
            if inspect_attempts:
                return {
                    "fault_digest": fault_digest,
                    "host_failure_at": failure["at_epoch"],
                    "attempts": [
                        {"digest": digest, "charger_started_at": row["startTime"], "start_ms": row["startMs"]}
                        for digest, row in sorted(candidates.items())
                    ],
                    "charging_started": False,
                }
            repaired_at = time.time()
            if not math.isfinite(repaired_at) or not 0 < fault["at_epoch"] <= repaired_at:
                raise RecoveryRequiredError("host clock precedes the saved native fault")
            audit_history(journal, spec.digest, list(native.history), False)
            summary = {"unassigned_attempts": len(unassigned)}
            write_intent(journal, ControlIntent(intent["mode"], intent["revision"]), "paused")
            journal.put(
                "native_start_attempt_recovery",
                {
                    "prior_fault": fault,
                    "prior_failure": failure,
                    "prior_intent": intent,
                    "superseded_test_proofs": superseded,
                    "native_digest": native.digest,
                    "at_epoch": repaired_at,
                    **({"confirmed_attempt_digest": confirmed_attempt[1]} if confirmed_attempt is not None else {}),
                    **summary,
                },
            )
        else:
            # Publish saved rejection before considering physical closure or testing for unrelated requests.
            if journal.db.execute("SELECT 1 FROM sqlite_master WHERE name='managed_requests'").fetchone():
                settle_saved_stop_rejections(journal)
                _complete_history_stops(journal, stop_rejections(journal))
                if not _history_pause_is_only_pending_request(journal):
                    raise RecoveryRequiredError(
                        "history reconciliation requires the matching native fault and a settled journal"
                    )
            current = list(native.history)
            recording_policy: dict[str, Any] | None = policy
            # A digest-bound omission can retire under the original strict policy once its records return.
            typed_omission = failure.get("source") in (ORIGINAL_HISTORY_OMISSION, STARTUP_HISTORY_OMISSION)
            if typed_omission and journal.get("native_history_policy") is None:
                try:
                    inspect_history(journal, spec.digest, current, False)
                except MissingOriginalHistoryError:
                    pass
                else:
                    recording_policy = None
            summary = record_history_policy(journal, recording_policy, current)
        journal.fault.clear()
        journal.phase.recover()
        journal.control.hold(control)
    return {**summary, "fault_cleared": True, "charging_started": False}
