"""Optional read-only explanations of retained facts; these summaries grant no control or recovery permission."""

from __future__ import annotations

import math
import sqlite3
import time
from dataclasses import asdict
from typing import TYPE_CHECKING, Any

from .control_decisions import StopDecision
from .events import OBSERVATION_ACTIONS
from .managed_intent import unfinished_owner_requests
from .managed_native_repair import AUDITS, REVOCATIONS, repair_pending, repair_revoked, repair_sources
from .managed_sources import ORDINARY_HOLD
from .security import SecurityError
from .stop_settlement import (
    STOP_SESSION,
    StopPredecessors,
    bound_stop_ids,
    owner_stop_reply,
    predecessor_stop_reply,
    resolve_joined_stop_acceptance,
    stop_receipt_rejected,
)
from .store import RecoveryRequiredError, fingerprint

if TYPE_CHECKING:
    from .managed import ManagedController

FAULTS = frozenset(
    {
        "owner_release_unconfirmed",
        "native_authority_or_preservation_failed",
        "measured_output_limit_exceeded",
        "station_composite_current_exceeded",
        "station_ceiling_lost",
        "owner_control_or_delivery_uncertain",
        "operator_debt_reconciled_at_zero",
        "native_observation_unavailable",
        "native_repair_publication_pending",
        "owner_release_pending",
        "status_unavailable",
        "current_update_pending",
        "start_operation_pending",
        "listener_certificate_expiring",
        "temporary_schedule_cleanup_unconfirmed",
        "temporary_schedule_awaiting_start_report",
        "temporary_schedule_stop_unconfirmed",
    }
)
ACTIONS = frozenset(
    {
        "pause",
        "app_control",
        "start",
        "stop_session",
        "start_test",
        "arm_cloud_test",
        "set_current",
        "temporary_schedule",
    }
)
ORDINARY_CLOSURE = "ordinary_session_closure_pending"


# Reject implausible/overflowing times without trying to reconstruct missing historical receipt timestamps.
def timestamp(value: Any) -> float | None:
    return float(value) if type(value) in (int, float) and 0 < value < 2**53 and math.isfinite(value) else None


# A worker disappearing is distinct from shielded I/O still owned by the gateway.
def worker_state(worker: Any) -> str:
    return "absent" if worker is None else "cancelled" if worker.cancelled() else "done" if worker.done() else "running"


# Protocol snapshots already contain bounded labels, counts and close codes, rather than frames or identifiers.
def protocol_snapshot(c: ManagedController) -> dict[str, Any]:
    runtime, gateway = c.session.runtime.status, c.session.gateway
    return {
        "charger": {
            "rpc": gateway.charger.diagnostics.snapshot(),
            "fault": runtime.charger_fault.snapshot(),
            "reply_clock": gateway.charger_clock.source,
            "composite_time_outside_coverage": gateway.controls.composite_time_outside_coverage,
            "release_timing": asdict(gateway.controls.release_timing),
        },
        "cloud": {"rpc": gateway.vendor.diagnostics.snapshot(), "fault": runtime.vendor_fault.snapshot()},
        "reconnects": runtime.reconnects,
        "connection_attempts": runtime.vendor_attempts,
        "recent_handler_failures": len(gateway.failures),
        "delivery_blocked": runtime.delivery_blocked,
        "delivery_cause": runtime.delivery_blocked_cause
        if runtime.delivery_blocked_cause in ("storage", "reconciliation")
        else None,
    }


# Exact current and verified ancestor markers matter; unrelated old audit rows cannot explain today's fault.
def fault_summary(c: ManagedController) -> tuple[dict[str, Any] | None, list[str], str]:
    journal = c.session.journal
    fault = journal.fault.read()
    if not fault:
        return None, [], "not_assessed"
    sources = repair_sources(journal, fault)
    for name in (AUDITS, REVOCATIONS):
        markers = journal.get(name, {})
        if not isinstance(markers, dict):
            raise ValueError("diagnostic audit metadata is unavailable")
        for source in sources:
            key = fingerprint(source)
            if key not in markers:
                continue
            marker = markers[key]
            if (
                not isinstance(marker, dict)
                or type(marker.get("version")) is not int
                or marker.get("version") != 1
                or marker.get("fault") != source
                or not isinstance(marker.get("attempt"), str)
                or len(marker["attempt"]) != 32
                or any(character not in "0123456789abcdef" for character in marker["attempt"])
            ):
                raise ValueError("diagnostic audit identity is unavailable")
            if name == REVOCATIONS:
                refusal = marker.get("typed_refusal")
                if not isinstance(refusal, dict) or refusal.get("stage") not in (
                    "identity",
                    "content",
                    "configuration",
                    "history",
                    "resources",
                ):
                    raise ValueError("diagnostic refusal evidence is unavailable")
    first = sources[-1]
    code = first.get("classification")
    summary = {"code": code if code in FAULTS else "other_fault", "first_at": timestamp(first.get("at_epoch"))}
    blockers, recovery = ["fault_latched"], "not_assessed"
    if repair_revoked(journal, fault):
        blockers.append("strict_native_refusal")
        recovery = "strict_refusal"
    if repair_pending(journal, fault):
        audits = c.native.repair_audits
        saving = (
            audits is not None
            and audits.pending is not None
            and audits.pending_storage_error is not None
            and audits.pending[0].fault in sources
        )
        blockers.append("native_repair_publication_pending" if saving else "native_audit_outcome_unknown")
        if recovery != "strict_refusal":
            recovery = "verification_pending" if saving else "audit_outcome_unknown"
    return summary, blockers, recovery


# Receipt states remain durable facts; neither a completed worker nor an old accepted time proves physical success.
def pending_commands(c: ManagedController, now: float) -> tuple[list[dict[str, Any]], int]:
    intent = c.requests.intent()
    # Once a newer app intent won, old uncertain Returns are receipt history rather than pending work.
    rows = [
        row
        for row in unfinished_owner_requests(c.session.journal, include_pause=True)
        if not (
            intent.mode == "app"
            and row["action"] == "app_control"
            and row["state"] == "uncertain"
            and row["revision"] < intent.revision
        )
    ]
    commands = []
    journal = c.session.journal
    outcomes = journal.outcomes
    for row in rows[:5]:
        command = outcomes.owner(row["id"], include_wires=True, row=row)
        if command is None:
            raise ValueError("diagnostic receipt metadata is unavailable")
        accepted = timestamp(command.result.get("accepted_at"))
        age = now - accepted if accepted is not None and accepted <= now else None
        reply_known = command.reply_known or (
            command.action == STOP_SESSION
            and (
                resolve_joined_stop_acceptance(outcomes, command.identifier, command.result.get("_session_stop"))
                is not None
                or stop_receipt_rejected(journal, command.identifier)
            )
        )
        confirmation = "reply_received" if reply_known else "unknown" if command.state == "uncertain" else "pending"
        commands.append(
            {
                "action": command.action if command.action in ACTIONS else "other",
                "state": command.state,
                "accepted_at": accepted,
                "age_seconds": age,
                "confirmation": confirmation,
            }
        )
    return commands, len(rows)


# Report only the reply for the saved attempt or an exact predecessor selected by the shared Stop decision.
def ordinary_closure_outcome(c: ManagedController, local: int) -> str:
    journal = c.session.journal
    attempt = journal.get(ORDINARY_HOLD, {}).get("closure_stop")
    if attempt is None:
        return "pending"
    if not isinstance(attempt, dict):
        return "unconfirmed"
    ticket, boot, decision = (attempt.get(key) for key in ("ticket", "boot", "decision"))
    if not isinstance(ticket, str) or not isinstance(boot, str):
        return "unconfirmed"
    if not all(len(value) == 32 and value.isprintable() for value in (ticket, boot)):
        return "unconfirmed"
    if decision == StopDecision.ACCEPTED.value:
        return "accepted"  # The shared decision saved an exact prior acceptance on this hold.
    if decision == StopDecision.WAIT_FOR_REPORT.value:
        binding = attempt.get("predecessor")
        if not isinstance(binding, dict) or binding.get("joined") != 1:
            return "unconfirmed"
        earlier = StopPredecessors(
            local,
            local_requests=bound_stop_ids(binding, "local_attempts", ticket),
            owner_wires=bound_stop_ids(binding, "owner_wire_attempts", ticket),
            vendor_mutations=bound_stop_ids(binding, "vendor_attempts", ticket),
            unidentified_shutdown_stop=binding.get("unidentified_shutdown_stop") is True,
        )
        reply = predecessor_stop_reply(journal.outcomes, local, earlier)
        if reply is not None:
            return reply.lower()
        windows = c.session.gateway.charger.reply_windows(live_only=True)
        attempts = {
            "local": earlier.local_requests,
            "owner_wire": earlier.owner_wires,
            "vendor": earlier.vendor_mutations,
        }
        if windows and any(
            session == local and identifier in attempts.get(origin, ())
            for origin, identifier, session in journal.outcomes.open_stop_replies(windows, boot=boot)
        ):
            return "joined"
        return "unconfirmed"
    if decision == StopDecision.SEND.value:
        wires = tuple(
            wire
            for wire in journal.outcomes.owner_wires("ticket", ticket)
            if wire.boot == boot
            and wire.request is None
            and wire.action == "RemoteStopTransaction"
            and wire.local == local
        )
        reply = owner_stop_reply(wires)
        return reply.lower() if reply is not None else "unconfirmed"
    return "unconfirmed"


# Local closure needs both the exact Stop report and a fresh independent reading at verified zero.
def ordinary_closure_verified(c: ManagedController, local: int, now: float) -> bool:
    if not c.session.journal.outcomes.stop_report_closed(local):
        return False
    native = c.native.current_idle_admission_sample()
    if native is None or not 0 <= now - native.physical.observed_at <= 5 or not native.is_fresh(5):
        return False
    try:
        c.native.require(native, closed=True)
    except SecurityError:
        return False
    return c.native.station_zero_refusal(list(native.physical.resources)) is None


# A native-first closure is waiting for the missing exact report. Never use a different session's evidence.
def missing_stop_report(c: ManagedController) -> int | None:
    journal = c.session.journal
    hold = journal.get(ORDINARY_HOLD, {})
    local = hold.get("local")
    if (
        hold.get("reason") == "native_closure_pending"
        and type(local) is int
        and local == journal.active()
        and c.ordinary.active()
        and journal.vendor_id(local) is not None
        and c.ordinary.start_digest(local) == hold.get("start")
        and journal.outcomes.closing_report(local) is None
    ):
        return local
    return None


# Report the age of this hold separately from the age of a charging transaction.
def closure_progress(c: ManagedController, local: int, now: float, *, missing: bool, delivery: bool) -> dict[str, Any]:
    journal = c.session.journal
    hold = journal.get(ORDINARY_HOLD, {})
    outcome = ordinary_closure_outcome(c, local)
    since = timestamp(hold.get("at_epoch"))
    elapsed = c.ordinary.control.unplug_elapsed(hold)
    if elapsed is None and since is not None and now >= since:
        elapsed = now - since
    reported = journal.outcomes.closing_report(local) is not None
    if delivery:
        action = "await_cloud_acknowledgement"
    elif reported:
        action = "await_native_closure"
    elif missing:
        action = "check_missing_stop_report"
    elif outcome == "rejected":
        action = "owner_pause"
    elif outcome == "unconfirmed":
        action = "check_stop_outcome"
    else:
        action = "await_stop_report"
    return {
        "closure_session_id": local,
        "closure_stop_outcome": outcome,
        "closure_report_received": reported,
        "closure_age_seconds": elapsed,
        "closure_next_action": action,
    }


# A Return can be waiting behind routine observations without a failed command or a disconnected cloud.
def return_backlog(
    c: ManagedController, status: dict[str, Any], commands: list[dict[str, Any]]
) -> dict[str, Any] | None:
    if not status.get("return_pending") or not status.get("pending_observations"):
        return None
    head = c.session.journal.db.execute("SELECT action FROM outbox ORDER BY seq LIMIT 1").fetchone()
    if head is None or head[0] not in OBSERVATION_ACTIONS:
        return None
    age = next((row["age_seconds"] for row in commands if row["action"] == "app_control"), None)
    return {
        "action": head[0],
        "observations": status["pending_observations"],
        "age_seconds": age,
        "next_action": "await_cloud_acknowledgement",
    }


# This synchronous projection reads retained state only: it never calls tick, audit, reconciliation or charger I/O.
def snapshot(c: ManagedController, status: dict[str, Any], now: float | None = None) -> dict[str, Any]:
    current = time.time() if now is None else now
    try:
        if "pending_lifecycle_events" in status and status["pending_lifecycle_events"] is None:
            raise ValueError("diagnostic queue counts are unavailable")
        fault, blockers, recovery = fault_summary(c)
        commands, count = pending_commands(c, current)
        gateway, journal = c.session.gateway, c.session.journal
        reconciliation = status.get("operator_reconciliation_required", False)
        owner_closure_pending = False
        closure_session = None
        missing = False
        backlog = return_backlog(c, status, commands)
        expired = c.charging.expired_unbound_start()
        if (
            fault is None
            and status.get("state") in ("reconciling", "waiting_for_cloud")
            and status.get("fault") is None
            and status.get("charger_connected") is True
            and status.get("boot_verified") is True
        ):
            if status.get("state") == "reconciling":
                owner_recovery = gateway.controls.decisions.recovery
                local = owner_recovery.held_owner_closure(c)
                if local is None and owner_recovery.held_owner_stop_pending(c):
                    local = journal.active()
                owner_closure_pending = local is not None and c.native.owner_closure_observed(local, current)
            closure_session = c.ordinary.held_unplugged_session()
            if closure_session is None:
                closure_session = missing_stop_report(c)
                missing = closure_session is not None
        closure_verified = closure_session is not None and ordinary_closure_verified(c, closure_session, current)
        closure_delivery_pending = (
            closure_verified
            and journal.db.execute(
                "SELECT 1 FROM outbox o JOIN transactions t ON t.local=o.local "
                "WHERE o.local=? AND o.action='StopTransaction' AND o.payload=t.stop LIMIT 1",
                (closure_session,),
            ).fetchone()
            is not None
        )
        for present, reason in (
            (status.get("fault") == "native_observation_unavailable", "native_observation_unavailable"),
            (status.get("fault") == "current_update_pending", "current_update_pending"),
            (status.get("fault") == "start_operation_pending", "start_operation_pending"),
            (gateway.authorisation.pending(), "cloud_start_pending"),
            (gateway.authorisation.expired_pending(), "cloud_start_grant_expired"),
            (status.get("charger_connected") is False, "charger_disconnected"),
            (owner_closure_pending, "owner_session_closure_pending"),
            (missing, "stop_report_missing"),
            (expired, "expired_unbound_start"),
            (backlog is not None, "return_waiting_for_reports"),
            (bool(status.get("cloud_report_delay")), "cloud_report_delayed"),
            (closure_session is not None and not closure_verified, ORDINARY_CLOSURE),
            (status.get("cloud_connected") is False, "cloud_disconnected"),
            (status.get("boot_verified") is False, "boot_unverified"),
            (
                status.get("desired_control") == "paused" and status.get("local_hold_verified") is not True,
                "pause_verification_pending",
            ),
            (
                closure_delivery_pending or bool(status.get("pending_lifecycle_events")),
                "lifecycle_acknowledgement_pending",
            ),
            (reconciliation is True, "command_outcome_unknown"),
            (type(reconciliation) is not bool, "status_unavailable"),
            (bool(status.get("vendor_reply_storage_pending")), "vendor_reply_storage_pending"),
            (c.session.runtime.status.delivery_blocked_cause == "storage", "delivery_storage_pending"),
            (
                bool(journal.get("trial_preservation_fault") or journal.get("trial_inventory_fault")),
                "preservation_review_required",
            ),
        ):
            if present:
                blockers.append(reason)
        return {
            "schema_version": 1,
            "available": True,
            "sampled_at": current,
            "original_fault": fault,
            "current_fault": status.get("fault") if status.get("fault") in FAULTS else None,
            "blockers": blockers,
            **({"return_wait": backlog} if backlog is not None else {}),
            **({"start_next_action": "review_local_start"} if expired else {}),
            **(
                closure_progress(c, closure_session, current, missing=missing, delivery=closure_delivery_pending)
                if closure_session is not None and (not closure_verified or closure_delivery_pending)
                else {}
            ),
            **({"closure_delivery_pending": True} if closure_delivery_pending else {}),
            "recovery": recovery,
            "pending_commands": commands,
            "pending_command_count": count,
            "commands_truncated": count > len(commands),
            "workers": {
                "current": worker_state(c.current.worker),
                "start": worker_state(c.charging.worker),
                "owned_io_pending": bool(gateway.controls._operations or gateway.charger._pending),
            },
            "protocol": protocol_snapshot(c),
        }
    except (
        sqlite3.Error,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        RecursionError,
        SecurityError,
        RecoveryRequiredError,
    ):
        # Optional diagnostic reads cannot suppress required settlement, restrictive work or future supervision.
        return {
            "schema_version": 1,
            "available": False,
            "sampled_at": current,
            "unavailable_reason": "evidence_unavailable",
        }
