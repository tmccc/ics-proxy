# Modified for the standalone iCS proxy repository.
"""Diagnostic projections inspect real retained state without acquiring control or manufacturing confirmation."""

import asyncio
import json
import sqlite3
import threading
import time
import uuid
from types import SimpleNamespace

import pytest

from ics_proxy_core.engine import trial_handover_evidence
from ics_proxy_core.engine.command_outcomes import OwnerWire
from ics_proxy_core.engine.command_processor import CommandPriority
from ics_proxy_core.engine.control_decisions import StopDecision
from ics_proxy_core.engine.managed_diagnostics import snapshot
from ics_proxy_core.engine.managed_native_repair import AUDITS, REVOCATIONS, NativeRepairAudits
from ics_proxy_core.engine.managed_sources import ORDINARY_HOLD
from ics_proxy_core.engine.managed_view import health_snapshot, publish_poll, refresh_for_read, with_reporting
from ics_proxy_core.engine.native_faults import NativeContentError
from ics_proxy_core.engine.native_http import NativeTransportUnavailableError
from ics_proxy_core.engine.rpc import _LateReceiver
from ics_proxy_core.engine.store import fingerprint
from tests.charge_rig import positive_flow, ready
from tests.current_rig import adjustable
from tests.managed_rig import healthy
from tests.prototype_rig import BOOT, START
from tests.runtime_rig import until
from tests.test_managed_local_schedule import MIDNIGHT, connection, overnight, status
from tests.test_managed_local_schedule_cutoff import begin, close
from tests.test_managed_service_cli import healthy_status
from tests.test_managed_unplug import UnpluggedSessionPeer, hold_unplugged_session
from tests.test_managed_vendor_catchup import CatchupBench
from tests.test_ordinary_recovery import close_session
from tests.tls_support import tls as tls
from tools import managed_proxy
from tools.managed_reporting import Reporting, ReportWriter


# Intent: even an otherwise healthy cached sample cannot hide a retained unbound cloud Start.
# Why: health recomputation must preserve the blocker independently of a producer's state label.
def test_health_explains_pending_cloud_start():
    result = health_snapshot(healthy_status(10000) | {"cloud_start_pending": True}, 10000)
    assert result["healthy"] is False and result["local_healthy"] is False
    assert result["health_blockers"] == ["cloud_start_pending"]


# Intent: a legacy status file may omit the evidence field and an explicit unknown requires verification.
# Why: a file health check must distinguish compatibility from a failed journal read.
def test_health_distinguishes_unreadable_from_absent_vendor_command_evidence():
    legacy = healthy_status(10000)
    assert "operator_reconciliation_required" not in legacy
    assert health_snapshot(legacy, 10000)["healthy"]
    for evidence, blocker in ((None, "status_unavailable"), (True, "command_outcome_unknown")):
        result = health_snapshot(legacy | {"operator_reconciliation_required": evidence}, 10000)
        assert result["healthy"] is False and result["local_healthy"] is False
        assert result["health_blockers"] == [blocker]


# Intent: a cloud outage and a simultaneous local verification failure both remain visible without changing health.
# Why: the connection symptom cannot hide an independent recovery/preservation/native-limit prerequisite.
@pytest.mark.parametrize("change", [{"phase": "recovering"}, {"preservation_failed": True}, {"native_limit_a": 32}])
def test_health_explanation_retains_local_failure_during_cloud_outage(change):
    result = health_snapshot(healthy_status(10000) | {"cloud_connected": False} | change, 10000)
    assert result["healthy"] is False and result["local_healthy"] is False
    assert set(result["health_blockers"]) == {"cloud_disconnected", "local_health_unverified"}


# Intent: a report stops claiming enough certificate validity as the sampled clock advances.
# Why: a cached healthy report can cross the required time limit before the next supervision poll.
def test_cached_health_ages_certificate_validity():
    source = healthy_status(10000) | {"checked_at": 10000, "certificate_remaining_seconds": 1801}
    assert health_snapshot(source, 10000)["healthy"]
    current = health_snapshot(source, 10002)
    assert not current["healthy"] and "certificate_validity_insufficient" in current["health_blockers"]


# Intent: publish the certificate warning alongside any existing fault or shutdown state.
# Why: the expiry warning must leave the primary charger fault or lifecycle state visible.
@pytest.mark.parametrize(
    ("state", "fault", "expected"),
    [
        ("healthy", None, ("degraded", "listener_certificate_expiring")),
        ("attention", "measured_output_limit_exceeded", ("attention", "measured_output_limit_exceeded")),
        ("stopping", None, ("stopping", None)),
    ],
)
async def test_expiring_certificate_preserves_primary_poll_status(
    tmp_path, tls, unused_tcp_port, monkeypatch, state, fault, expected
):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as rig:
        controller = rig.controller
        poll = await healthy(controller)
        if fault is not None:
            controller.fault(fault)
        poll.update(state=state, fault=fault)
        reporting = Reporting(managed_proxy.ROOT)
        now = time.time()
        published = publish_poll(controller, poll, pid=1, started=now, expires=now + 1200, observe=reporting.observe)
        live = refresh_for_read(controller, published)
        assert live["diagnostics"]["reporting_dropped_events"] == 0
        for status in (published, live, published["diagnostics"]["timeline"][-1]):
            assert (status["state"], status.get("fault")) == expected
        assert not live["healthy"] and "certificate_validity_insufficient" in live["health_blockers"]


# Intent: the status read uses the current delivery queue and cloud session acknowledgement together.
# Why: an acknowledgement between polls must not leave the previous blocker in Home Assistant.
async def test_status_refresh_projects_new_and_settled_lifecycle_queue(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, journal = b.controller, b.session.journal
        published = await healthy(c)
        published["diagnostics"] = snapshot(c, published)
        local = journal.start("fresh-view-start", START)["transactionId"]
        start = journal.next_delivery()
        assert start is not None and start.action == "StartTransaction"
        journal.mark_sent(start)
        journal.acknowledge(start, {"transactionId": 9000, "idTagInfo": {"status": "Accepted"}})
        journal.stop("fresh-view-stop", {"transactionId": local, "timestamp": START["timestamp"], "meterStop": 1100})
        stop = journal.next_delivery()
        assert stop is not None and stop.action == "StopTransaction"
        queued = refresh_for_read(c, published)
        assert queued["pending_lifecycle_events"] == 1 and not queued["sessions"][0]["cloud_acknowledged"]
        assert "lifecycle_acknowledgement_pending" in queued["diagnostics"]["blockers"]

        journal.mark_sent(stop)
        journal.acknowledge(stop, {})
        current = refresh_for_read(c, queued)
        assert current["pending_lifecycle_events"] == 0 and current["sessions"][0]["cloud_acknowledged"]
        assert "lifecycle_acknowledgement_pending" not in current["diagnostics"]["blockers"]


# A fault latched between polls supersedes the cached healthy state and both Start hints.
# Intent: Read management status after a fault latches and before the next poll.
# Why: A cached healthy status must not keep controls available after authority is withdrawn.
async def test_live_status_projects_new_latched_fault_before_poll(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c = b.controller
        published = dict(await healthy(c), running=True, certificate_remaining_seconds=86400)
        assert published["normal_start_ready"] and published["test_start_ready"]
        fault = "measured_output_limit_exceeded"
        c.fault(fault)
        live = refresh_for_read(c, published)
        assert (live["state"], live["fault"]) == ("attention", fault)
        assert not live["local_healthy"] and not live["owner_control_enabled"]
        assert not live["normal_start_ready"] and not live["test_start_ready"]
        assert not live["can_start"] and not live["can_start_test"]
        assert published["state"] == "healthy" and published.get("fault") is None


# Intent: fresh proof of either side of an exact owner closure explains the saved hold.
# Why: an inconclusive lifecycle reading cannot establish readiness, but it is current diagnostic evidence.
@pytest.mark.parametrize("ocpp_first", [False, True], ids=["native-first", "ocpp-first"])
async def test_exact_owner_closure_has_a_fresh_lifecycle_blocker(
    tmp_path, tls, unused_tcp_port, monkeypatch, ocpp_first
):
    async with overnight(tmp_path, tls, unused_tcp_port, monkeypatch) as (rig, clock):
        async with connection(rig, "owner-closure-diagnostics") as test:
            c, journal, bench = test.controller, test.session.journal, rig.bench
            local, meter_start = await begin(test, clock)
            bench.vendor_available = True
            await until(lambda: test.session.runtime.vendor_registered, timeout=20)
            clock.now = MIDNIGHT + 30
            if ocpp_first:
                await close(test, clock, local, meter_start)
            bench.firmware.active = local if ocpp_first else None
            bench.cp, bench.connection = "A", "Unplug"
            bench.firmware.requested_current = 0
            rig.peer.permission_enabled = False

            await c.tick()
            poll = await c.tick()
            assert poll["state"] == "reconciling" and poll["cloud_connected"] is True
            assert journal.outcomes.stop_report_closed(local) is ocpp_first
            assert bench.firmware.effective_limit() == 0 and not journal.fault.latched()
            before = journal.db.total_changes, list(bench.device_calls)
            reporting = Reporting(managed_proxy.ROOT)
            now = time.time()
            published = publish_poll(c, poll, pid=1, started=now, expires=now + 3600, observe=reporting.observe)
            live = refresh_for_read(c, published)
            reason = "owner_session_closure_pending"
            assert reason in published["diagnostics"]["blockers"]
            assert reason in live["diagnostics"]["blockers"]
            assert not live["local_hold_verified"] and live["native_observed_at"] is None
            assert reason not in snapshot(c, live, now=c.native.last_verified_at + 6)["blockers"]
            with monkeypatch.context() as elapsed:
                elapsed.setattr(
                    trial_handover_evidence,
                    "time",
                    SimpleNamespace(time=time.time, monotonic=lambda: time.monotonic() + 6),
                )
                assert reason not in snapshot(c, live)["blockers"]
            assert (journal.db.total_changes, bench.device_calls) == before

            gateway = test.session.gateway
            boot, sequence = gateway.boot_observation, c.native.last_resolved_read
            assert (await bench.call(test.charger, "new-boot-same-configuration", "BootNotification", BOOT))[0] == 3
            assert gateway.boot_observation != boot and c.native.last_resolved_read == sequence
            live = refresh_for_read(c, published)
            assert live["boot_verified"] and reason not in live["diagnostics"]["blockers"]
            poll = await c.tick()
            assert c.native.last_resolved_read > sequence and reason in snapshot(c, poll)["blockers"]

            if not ocpp_first:
                await close(test, clock, local, meter_start)
            bench.firmware.active = None
            bench.cp, bench.connection = "B", "Plug"
            verified = await status(test, lambda value: value["normal_start_ready"])
            assert reason not in snapshot(c, verified)["blockers"]


# Intent: explain the exact mapped session holding app control after unplugging, even without publishable telemetry.
# Why: the retained wait belongs to one journal session until both sides have confirmed closure.
@pytest.mark.parametrize("reply", ["Accepted", "Rejected"])
async def test_ordinary_unplug_diagnostics_bind_the_current_mapped_session(
    tmp_path, tls, unused_tcp_port, monkeypatch, reply
):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as test:
        c, rig = test.controller, test.rig
        journal = c.session.journal
        local = await positive_flow(test, "daily")
        await healthy(c)
        rig.bench.cp, rig.bench.connection = "A", "Unplug"
        rig.peer.paused, rig.peer.permission_enabled = True, False
        poll = await c.tick()
        assert poll["state"] == "reconciling"
        assert rig.bench.firmware.effective_limit() == 0
        assert poll.get("native_observed_at") is None
        detail = snapshot(c, poll)
        assert "ordinary_session_closure_pending" in detail["blockers"]
        assert detail["closure_session_id"] == local
        assert detail["closure_stop_outcome"] == "pending"

        before_stop = journal.get(ORDINARY_HOLD)
        boot, ticket, call_id = test.session.gateway.boot_observation, uuid.uuid4().hex, uuid.uuid4().hex
        assert boot is not None
        attempt = {"ticket": ticket, "boot": boot, "decision": StopDecision.SEND.value}
        saved = {**before_stop, "closure_stop": attempt}
        journal.put(ORDINARY_HOLD, saved)
        unrelated = OwnerWire(
            uuid.uuid4().hex, None, ticket, uuid.uuid4().hex, "RemoteStopTransaction", local, None, reply
        )
        journal.outcomes.record_owner_wire(unrelated)
        assert snapshot(c, poll)["closure_stop_outcome"] == "unconfirmed"
        wire = OwnerWire(call_id, None, ticket, boot, "RemoteStopTransaction", local, None)
        journal.outcomes.record_owner_wire(wire)
        assert snapshot(c, poll)["closure_stop_outcome"] == "unconfirmed"

        joined = {
            "ticket": uuid.uuid4().hex,
            "boot": boot,
            "decision": StopDecision.WAIT_FOR_REPORT.value,
            "predecessor": {"joined": 1, "owner_wire_attempts": [call_id]},
        }
        journal.put(ORDINARY_HOLD, {**before_stop, "closure_stop": joined})
        assert snapshot(c, poll)["closure_stop_outcome"] == "unconfirmed"
        peer, loop = test.session.gateway.charger, asyncio.get_running_loop()

        # Exercise actual timer deadlines while the status decision still owns its event-loop turn.
        def retain_window(wire_id, deadline):
            timer = loop.call_at(deadline, peer._finish_late_receiver, wire_id)
            peer._late_receivers[wire_id] = _LateReceiver(timer, CommandPriority.RESTRICT, lambda _: None, None)

        try:
            retain_window(unrelated.wire, loop.time() + 30)
            assert snapshot(c, poll)["closure_stop_outcome"] == "unconfirmed"
            retain_window(call_id, loop.time() + 30)
            assert snapshot(c, poll)["closure_stop_outcome"] == "joined"
            peer._finish_late_receiver(call_id)
            retain_window(call_id, loop.time() - 1)
            assert peer._late_receivers[call_id].timer.when() < loop.time()
            assert snapshot(c, poll)["closure_stop_outcome"] == "unconfirmed"
        finally:
            peer._finish_late_receiver(call_id)
            peer._finish_late_receiver(unrelated.wire)
        assert snapshot(c, poll)["closure_stop_outcome"] == "unconfirmed"
        journal.outcomes.record_owner_reply(wire, [3, call_id, {"status": reply}])
        assert snapshot(c, poll)["closure_stop_outcome"] == reply.lower()

        journal.put(ORDINARY_HOLD, saved)
        detail = snapshot(c, poll | {"state": "waiting_for_cloud", "cloud_connected": False})
        assert detail["closure_stop_outcome"] == reply.lower()
        assert detail["closure_age_seconds"] >= 0
        assert detail["closure_next_action"] == ("owner_pause" if reply == "Rejected" else "await_stop_report")
        assert "cloud_disconnected" in detail["blockers"]
        assert call_id not in json.dumps(detail) and ticket not in json.dumps(detail) and boot not in json.dumps(detail)

        journal.put(ORDINARY_HOLD, {**saved, "start": "unrelated start"})
        assert "closure_session_id" not in snapshot(c, poll)
        assert "closure_stop_outcome" not in snapshot(c, poll)
        journal.put(ORDINARY_HOLD, saved)
        assert (
            await rig.bench.call(
                test.charger,
                uuid.uuid4().hex,
                "StopTransaction",
                {"transactionId": local, "timestamp": START["timestamp"], "meterStop": 1100},
            )
        )[0] == 3
        assert snapshot(c, poll)["closure_session_id"] == local
        journal.put(ORDINARY_HOLD, {**saved, "revision": c.requests.intent().revision + 1})
        assert "closure_session_id" not in snapshot(c, poll)


# Intent: a genuine Stop awaiting iCS is distinct from closure still awaiting independent charger verification.
# Why: neither the queued Stop nor a stale native reading alone proves the charger is closed at zero.
@pytest.mark.parametrize("cloud_online", [True, False], ids=["delayed-ack", "offline"])
async def test_ordinary_unplug_diagnostics_reports_ack_wait_only_after_current_idle_proof(
    tmp_path, tls, unused_tcp_port, monkeypatch, cloud_online
):
    async with ready(
        tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer, bench_type=CatchupBench
    ) as test:
        c, rig, journal = test.controller, test.rig, test.session.journal
        local = await hold_unplugged_session(test)
        rig.peer.retained_local = local
        bench = rig.bench
        bench.hold_stop = START["timestamp"]
        if not cloud_online:
            await bench.vendor_outage()
            await until(lambda: not test.session.runtime.vendor_registered)
        try:
            await close_session(rig, test.session, test.charger, local, delivered=False)
            if cloud_online:
                await asyncio.wait_for(bench.stop_waiting.wait(), 8)
            poll = await c.tick()
            detail = snapshot(c, poll)
            assert "ordinary_session_closure_pending" in detail["blockers"]
            assert "closure_delivery_pending" not in detail

            rig.peer.retained_local = None
            poll = await c.tick()
            before = journal.db.total_changes, list(bench.device_calls)
            detail = snapshot(c, poll)
            assert detail["closure_delivery_pending"] is True and detail["closure_session_id"] == local
            assert "ordinary_session_closure_pending" not in detail["blockers"]
            assert "lifecycle_acknowledgement_pending" in detail["blockers"]
            assert ("cloud_disconnected" in detail["blockers"]) is not cloud_online
            assert "closure_delivery_pending" not in snapshot(c, poll, now=c.native.last_verified_at + 6)
            assert (journal.db.total_changes, bench.device_calls) == before
        finally:
            bench.release_stop.set()
        if cloud_online:
            await until(lambda: journal.next_delivery() is None)
            settled = snapshot(c, poll)
            assert "closure_delivery_pending" not in settled
            assert "ordinary_session_closure_pending" not in settled["blockers"]


# Intent: natural owner closure retains automatic handback while a fresh native read remains unavailable.
# Why: waiting for that read while the manufacturer connection is registered is not a cloud failure.
async def test_owner_closure_pause_does_not_report_a_cloud_failure(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with overnight(tmp_path, tls, unused_tcp_port, monkeypatch) as (rig, clock):
        async with connection(rig, "owner-closure-online") as test:
            c, bench = test.controller, rig.bench
            local, meter_start = await begin(test, clock)
            bench.vendor_available = True
            await until(lambda: test.session.runtime.vendor_registered, timeout=20)
            clock.now = MIDNIGHT + 30
            await close(test, clock, local, meter_start)
            bench.firmware.active = local
            bench.cp, bench.connection = "B", "Plug"
            bench.firmware.requested_current = 0
            assert (await c.tick())["state"] == "reconciling"
            bench.firmware.active = None
            observe = c.native.observe
            observations = 0

            # Let independent closure resolve before a read failure interrupts automatic handback.
            async def lose_read_after_closure():
                nonlocal observations
                observations += 1
                if observations > 1:
                    raise NativeTransportUnavailableError("independent charger reading is unavailable")
                return await observe()

            with monkeypatch.context() as outage:
                outage.setattr(c.native, "observe", lose_read_after_closure)
                poll = await c.tick()
            live = refresh_for_read(c, poll)
            assert live["desired_control"] == "paused" and live["cloud_connected"] is True
            assert "pause_reason" not in live
            assert c.requests.offline_pause_current(c.requests.intent())
            assert bench.firmware.effective_limit() == 0
            restored = await status(test, lambda value: value["normal_start_ready"])
            assert restored["desired_control"] == "app" and restored["cloud_connected"] is True


# Intent: strict/unknown audit markers affect only their exact fault, without authorizing any recovery action.
# Why: diagnostic text must preserve the distinction between a measured fault and a permanently stricter refusal.
@pytest.mark.parametrize("kind", ["healthy", "measured", "strict", "unknown", "unrelated"])
async def test_fault_diagnostics_are_read_only_and_bound_to_current_fault(
    tmp_path, tls, unused_tcp_port, monkeypatch, kind
):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, j = b.controller, b.session.journal
        status = await healthy(c)
        if kind != "healthy":
            c.fault("measured_output_limit_exceeded")
            fault = j.get("managed_control_fault")
            if kind in ("strict", "unknown", "unrelated"):
                service = NativeRepairAudits(j, lambda value: value == fault)
                attempt = service.begin("diagnostic-test", 1, 1, "test-boot", c.requests.intent().revision)
                if kind != "unknown":
                    service.finish(attempt, "strict", NativeContentError("configuration", "synthetic strict input"))
                    if kind == "unrelated":
                        j.put(
                            REVOCATIONS,
                            {fingerprint({"classification": "different"}): j.get(REVOCATIONS)[fingerprint(fault)]},
                        )
        before = j.db.total_changes, j.get("control"), c.requests.intent(), list(b.rig.bench.device_calls)
        result = snapshot(c, status, now=10000)
        assert result["available"] and result["pending_commands"] == []
        assert (j.db.total_changes, j.get("control"), c.requests.intent(), b.rig.bench.device_calls) == before
        assert "pause" not in result and "can_return" not in result
        if kind == "healthy":
            assert result["original_fault"] is None and result["recovery"] == "not_assessed"
        else:
            assert result["original_fault"]["code"] == "measured_output_limit_exceeded"
            assert result["original_fault"]["first_at"] == j.get("managed_control_fault")["at_epoch"]
            assert result["recovery"] == {
                "strict": "strict_refusal",
                "unknown": "audit_outcome_unknown",
            }.get(kind, "not_assessed")


# Intent: real read refusal produces unavailable detail and later recovers without changing any receipt or command.
# Why: a diagnostic SQL error cannot escape into supervision or appear as an empty successful diagnostic result.
async def test_optional_diagnostic_sql_read_failure_is_honest_and_recovers(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, j = b.controller, b.session.journal
        status = await healthy(c)
        before = j.db.total_changes, list(b.rig.bench.device_calls)
        attempts = []

        # SQLite itself rejects the optional receipt read, including already prepared statements.
        def deny(action, first, second, database, trigger):
            if action == sqlite3.SQLITE_READ and first == "managed_requests":
                attempts.append(first)
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        j.db.set_authorizer(deny)
        try:
            result = snapshot(c, status)
            assert attempts and result["available"] is False and "blockers" not in result
        finally:
            j.db.set_authorizer(None)
        assert snapshot(c, status)["available"]
        assert (j.db.total_changes, b.rig.bench.device_calls) == before


# Intent: pending receipt time is known only when retained and the list remains bounded without copying private results.
# Why: old running/replacement results have no reliable acceptance timestamp and never establish physical success.
async def test_pending_diagnostics_keep_uncertainty_missing_times_and_bounds(
    tmp_path, tls, unused_tcp_port, monkeypatch
):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, j = b.controller, b.session.journal
        status = await healthy(c)
        for index in range(7):
            j.db.execute(
                "INSERT INTO managed_requests VALUES(?,?,?,?,?)",
                (
                    uuid.uuid4().hex,
                    "pause",
                    index,
                    "uncertain" if index % 2 else "running",
                    json.dumps({"accepted_at": 9990} if index == 6 else {"private": "DO_NOT_COPY"}),
                ),
            )
        before = j.db.total_changes
        value = snapshot(c, status, 10000)
        assert value["pending_command_count"] == 7 and value["commands_truncated"]
        assert len(value["pending_commands"]) == 5
        assert value["pending_commands"][0]["age_seconds"] == 10
        assert value["pending_commands"][1]["age_seconds"] is None
        assert value["pending_commands"][1]["confirmation"] == "unknown"
        assert "DO_NOT_COPY" not in json.dumps(value) and j.db.total_changes == before


# Intent: corrupt optional metadata and deeply nested receipt JSON report unavailable without escaping supervision.
# Why: a conservative control refusal is not evidence of a specific observed fault, and diagnostic parsing is optional.
@pytest.mark.parametrize(
    "corrupt", ["audit-map", "refusal-entry", "receipt-json", "version-bool", "version-float", "attempt-text"]
)
async def test_malformed_optional_evidence_cannot_invent_a_cause_or_escape(
    tmp_path, tls, unused_tcp_port, monkeypatch, corrupt
):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, j = b.controller, b.session.journal
        status = await healthy(c)
        c.fault("native_authority_or_preservation_failed")
        if corrupt == "audit-map":
            j.put(AUDITS, [])
        elif corrupt == "refusal-entry":
            j.put(REVOCATIONS, {fingerprint(j.get("managed_control_fault")): {"retained": True}})
        elif corrupt in ("version-bool", "version-float", "attempt-text"):
            fault = j.get("managed_control_fault")
            service = NativeRepairAudits(j, lambda value: value == fault)
            attempt = service.begin("diagnostic-test", 1, 1, "test-boot", c.requests.intent().revision)
            service.finish(attempt, "strict", NativeContentError("configuration", "synthetic strict input"))
            rows = j.get(REVOCATIONS)
            rows[fingerprint(fault)].update(
                {"attempt": "x" * 32}
                if corrupt == "attempt-text"
                else {"version": True if corrupt == "version-bool" else 1.0}
            )
            j.put(REVOCATIONS, rows)
        else:
            j.db.execute(
                "INSERT INTO managed_requests VALUES(?,?,?,'running',?)",
                (
                    uuid.uuid4().hex,
                    "pause",
                    0,
                    "[" * 2000 + "0" + "]" * 2000,
                ),
            )
        assert snapshot(c, status)["available"] is False


# Intent: unchanged polls do not grow the timeline; phase/recovery changes retain order and the original fault.
# Why: a bounded incident history must add evidence without generating one record per poll.
def test_reporting_timeline_is_bounded_and_keeps_phase_changes(tmp_path):
    reporter = Reporting(tmp_path)
    original = {"code": "measured_output_limit_exceeded", "first_at": 9000}
    status = {
        "state": "attention",
        "phase": "blocked",
        "checked_at": 10000,
        "diagnostics": {"available": True, "original_fault": original, "blockers": ["fault_latched"]},
    }
    first = with_reporting(status, reporter.observe(status))
    reporter.observe(status | {"checked_at": 10005})
    assert len(reporter.timeline) == 1
    status = status | {"phase": "recovering", "checked_at": 10010}
    changed = with_reporting(status, reporter.observe(status))
    assert [row["phase"] for row in changed["diagnostics"]["timeline"]] == ["blocked", "recovering"]
    assert first["diagnostics"]["timeline"][0]["phase"] == "blocked"
    for revision in range(30):
        status = status | {"control_revision": revision}
        changed = with_reporting(status, reporter.observe(status))
    assert len(changed["diagnostics"]["timeline"]) == 20
    assert changed["diagnostics"]["original_fault"] == original
    assert changed["diagnostics"]["timeline_scope"] == "current_process"
    assert not Reporting(tmp_path).timeline


# Keep the timestamp fixed so even a repeated transition cannot rely on wall-clock identity.
def revision_report(reporter, revision):
    status = {"state": "healthy", "control_revision": revision, "checked_at": 10000, "diagnostics": {}}
    return with_reporting(status, reporter.observe(status))


# Intent: count evictions separately from failed writes, even across partial retries and shutdown.
# Why: a permanently full retry queue used to discard transitions without telling the operator how many.
def test_reporting_counts_only_lost_transitions(tmp_path):
    reporter = Reporting(tmp_path)
    status_path, event_path = tmp_path / "status.json", tmp_path / "events.jsonl"
    event_path.mkdir()
    for revision in range(1, 26):
        report = revision_report(reporter, revision)
        reporter.write(report, status_path, event_path, managed_proxy.save_private, managed_proxy.event)
    assert report["diagnostics"]["reporting_errors"] == 25
    assert json.loads(status_path.read_text())["diagnostics"]["reporting_dropped_events"] == 5
    assert len(reporter.pending_events) == 20
    event_path.rmdir()

    # Let four pending writes succeed before the event file fails again.
    def partial_write(path, row):
        if row["sequence"] == 10:
            raise OSError("event file unavailable again")
        managed_proxy.event(path, row)

    unchanged = revision_report(reporter, 25)
    assert unchanged["diagnostics"]["reporting_dropped_events"] == 5
    reporter.write(unchanged, status_path, event_path, managed_proxy.save_private, partial_write)
    assert unchanged["diagnostics"]["reporting_errors"] == 26
    for snapshot_to_write in (report, {"state": "stopped"}):
        reporter.write(snapshot_to_write, status_path, event_path, managed_proxy.save_private, managed_proxy.event)
    assert json.loads(status_path.read_text())["diagnostics"]["reporting_dropped_events"] == 5
    events = [json.loads(line) for line in event_path.read_text().splitlines()]
    assert [(row["sequence"], row["control_revision"]) for row in events] == [(i, i) for i in range(6, 26)]


# Intent: count only gaps that surviving timelines cannot bridge when the output worker falls behind.
# Why: snapshots can be discarded while every transition is still available, including during shutdown.
@pytest.mark.parametrize("last, lost", [(25, 0), (45, 6)])
async def test_reporting_counts_coalesced_snapshot_gaps(tmp_path, last, lost):
    reporter = Reporting(tmp_path)
    entered, release = threading.Event(), threading.Event()
    events, losses = [], []

    # Hold the first write until later polls have filled the snapshot queue.
    def save(path, status):
        if not entered.is_set():
            entered.set()
            release.wait(5)
        if "diagnostics" in status:
            losses.append(status["diagnostics"]["reporting_dropped_events"])

    # Capture the events that actually reach the writer after snapshots are discarded.
    def write(report):
        reporter.write(report, tmp_path / "status", tmp_path / "events", save, lambda path, row: events.append(row))

    writer = ReportWriter(write)
    writer.submit(revision_report(reporter, 1))
    try:
        await until(entered.is_set)
        for revision in range(2, last + 1):
            writer.submit(revision_report(reporter, revision % 2))
        closing = asyncio.create_task(writer.close({"state": "stopped"}))
        await until(lambda: writer.closed)
    finally:
        release.set()
    await closing
    assert not writer.thread.is_alive() and reporter.output_errors == 0
    assert losses[0] == 0 and losses[1:] and set(losses[1:]) == {lost}
    assert [row["sequence"] for row in events] == [1, *range(lost + 2, last + 1)]


# Intent: actual file replacement/open failures remain optional, and a later write repairs both diagnostic outputs.
# Why: a directory or unavailable disk at a reporting path must not terminate the controller which called reporting.
@pytest.mark.parametrize("sink", ["status", "events"])
def test_reporting_io_failure_is_counted_without_escaping_and_can_recover(tmp_path, sink):
    reporter = Reporting(tmp_path)
    status_path, event_path = tmp_path / "status.json", tmp_path / "events.jsonl"
    blocked = status_path if sink == "status" else event_path
    blocked.mkdir()
    status = {"state": "healthy", "checked_at": 10000, "diagnostics": {"available": True}}
    value = with_reporting(status, reporter.observe(status))
    reporter.write(value, status_path, event_path, managed_proxy.save_private, managed_proxy.event)
    assert value["diagnostics"]["reporting_errors"] == 1
    blocked.rmdir()
    reporter.write(value, status_path, event_path, managed_proxy.save_private, managed_proxy.event)
    assert json.loads(status_path.read_text())["diagnostics"]["reporting_errors"] == 1
    assert json.loads(event_path.read_text())["state"] == "healthy"


# Intent: persist a missed transition before its successor, or on shutdown if that was the last transition.
# Why: a one-poll fault should survive a temporary event-file failure and process replacement.
@pytest.mark.parametrize("shutdown", [False, True])
def test_reporting_retries_failed_transition_in_order(tmp_path, shutdown):
    reporter = Reporting(tmp_path)
    status_path, event_path = tmp_path / "status.json", tmp_path / "events.jsonl"
    event_path.mkdir()
    fault = {"state": "attention", "checked_at": 10000, "diagnostics": {"available": True}}
    report = with_reporting(fault, reporter.observe(fault))
    reporter.write(report, status_path, event_path, managed_proxy.save_private, managed_proxy.event)
    assert report["diagnostics"]["reporting_errors"] == 1
    event_path.rmdir()
    status = (
        {"state": "stopped"}
        if shutdown
        else {"state": "healthy", "checked_at": 10005, "diagnostics": {"available": True}}
    )
    later = status if shutdown else with_reporting(status, reporter.observe(status))
    for _ in range(2):
        reporter.write(later, status_path, event_path, managed_proxy.save_private, managed_proxy.event)
    assert [json.loads(line)["state"] for line in event_path.read_text().splitlines()] == (
        ["attention"] if shutdown else ["attention", "healthy"]
    )


# Intent: show a mapped open session despite a native idle sample, without inventing its closing report.
# Why: verified zero alone cannot close the lifecycle or permit another Start.
async def test_idle_charger_with_missing_report_has_specific_wait(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer) as test:
        c, rig, journal = test.controller, test.rig, test.session.journal
        local = await positive_flow(test, "daily")
        await healthy(c)
        rig.bench.firmware.active = None
        rig.bench.firmware.requested_current = 0
        rig.peer.plan_session = None
        rig.peer.paused, rig.peer.permission_enabled = True, False
        rig.bench.cp, rig.bench.connection = "B", "Plug"
        for _ in range(3):
            poll = await c.tick()
        assert journal.active() == local and rig.bench.firmware.effective_limit() == 0
        before = list(rig.bench.device_calls)
        detail = snapshot(c, poll)
        assert detail["closure_session_id"] == local and detail["closure_age_seconds"] >= 0
        assert detail["closure_next_action"] == "check_missing_stop_report"
        assert "stop_report_missing" in detail["blockers"]
        assert not journal.outcomes.closing_report(local) and rig.bench.device_calls == before


# Intent: show a Return waiting for routine reports even when the service and cloud registration are healthy.
# Why: a queue held up by observations must remain distinct from a failed charging command.
async def test_diagnostics_explain_return_backlog(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as test:
        c, j = test.controller, test.session.journal
        c.command(uuid.uuid4().hex, "pause", c.requests.intent().revision)
        paused = await healthy(c)
        attempt = uuid.uuid4().hex
        c.command(attempt, "app_control", c.requests.intent().revision)
        for _ in range(3):
            j.enqueue("StatusNotification", {"connectorId": 1, "errorCode": "NoError", "status": "Available"})
        view = refresh_for_read(c, paused)
        detail = snapshot(c, view)
        assert detail["return_wait"]["action"] == "StatusNotification"
        assert detail["return_wait"]["observations"] == 3 and detail["return_wait"]["age_seconds"] >= 0
        assert "return_waiting_for_reports" in detail["blockers"]
        assert c.requests.receipt(attempt)["state"] == "accepted" and test.rig.bench.firmware.effective_limit() == 0
        await until(lambda: j.next_delivery() is None)
        assert "return_wait" not in snapshot(c, refresh_for_read(c, view))
        assert (await healthy(c))["station_ceiling_a"] == 6
