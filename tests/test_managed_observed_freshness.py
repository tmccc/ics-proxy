# Modified for the standalone iCS proxy repository.
"""Expiry at a real final Pause recheck stays inside managed supervision."""

import asyncio
import copy
import json
import sqlite3
import sys
import time
import uuid
from types import SimpleNamespace

import pytest

from ics_proxy_core.constants import HUB_PROFILE_ID
from ics_proxy_core.engine import managed_view, native_bounded_handover, trial_evidence, trial_handover_evidence
from ics_proxy_core.engine.managed_view import refresh_for_read
from ics_proxy_core.engine.native_faults import NativeContentError
from ics_proxy_core.engine.security import SecurityError, StaleEvidenceError
from ics_proxy_core.engine.store import RecoveryRequiredError
from ics_proxy_core.engine.trial_evidence import profile_projection
from tests.charge_rig import actual_stop, owner_start, positive_flow, ready, report_actual_stop
from tests.current_rig import adjustable, commissioned
from tests.managed_rig import healthy, starts
from tests.native_schedule_support import timer_bench
from tests.prototype_rig import BOOT, START
from tests.runtime_rig import until
from tests.tls_support import tls as tls
from tests.trial_peer import Bench


# Intent: a new charger lifecycle report retires the earlier dashboard measurement before the next poll.
# Why: the viewer cannot use power or session state taken before a genuine Start or Stop.
@pytest.mark.parametrize("event", ["start", "stop", "start-stop"])
async def test_charger_lifecycle_change_retires_older_live_measurement(
    tmp_path, tls, unused_tcp_port, monkeypatch, event
):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, j = b.controller, b.session.journal
        observed = await healthy(c)
        local = await positive_flow(b, "daily")
        if event == "stop":
            observed = await healthy(c)
            assert observed["charging_session_open"] is True and observed["power_w"] == 1440
        else:
            assert observed["charging_session_open"] is False and j.active() == local
        if event != "start":
            reply = await b.rig.bench.call(
                b.charger,
                "daily-natural-stop",
                "StopTransaction",
                {"transactionId": local, "timestamp": START["timestamp"], "meterStop": 1100},
            )
            assert reply[0] == 3 and j.active() is None
            b.rig.peer.permission_enabled = False
            b.rig.bench.cp, b.rig.bench.connection = "B", "Plug"
            await until(lambda: j.next_delivery() is None)
        stale = refresh_for_read(c, dict(observed, running=True, certificate_remaining_seconds=86400))
        assert stale["charging_session_open"] is None and stale["power_w"] is None
        assert not stale["healthy"] and not stale["owner_control_enabled"]
        assert not stale["can_start"] and not stale["can_set_current"]
        fresh = await healthy(c)
        assert fresh["charging_session_open"] is (event == "start")
        if event == "start":
            c.command(uuid.uuid4().hex, "pause", c.requests.intent().revision)
            await actual_stop(b, local)


# Intent: a newer native audit retires older displayed power even when the same session and wall time remain.
# Why: a newer observation can supersede the displayed sample even when both audits share a timestamp.
async def test_auxiliary_audit_retires_older_displayed_power(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, journal = b.controller, b.session.journal
        local = await positive_flow(b, "daily")
        published = dict(await healthy(c), running=True, certificate_remaining_seconds=86400)
        current = refresh_for_read(c, published)
        assert current["power_w"] == 1440 and current["charging_session_open"] is True
        previous = c.current_native_sample()
        observed_at = published["native_observed_at"]
        b.rig.peer.paused = True
        b.rig.bench.cp, b.rig.bench.connection = "B", "Plug"

        # Hold wall time constant across the two real audits so only the sequence distinguishes them.
        with monkeypatch.context() as clock:
            clock.setattr(trial_evidence, "time", SimpleNamespace(time=lambda: observed_at, monotonic=time.monotonic))
            newer = await c.native.read(closing_local=local, stop_only=True)
        assert newer.physical.observed_at == observed_at and newer.physical.power_w == 0
        assert newer.physical.native_transaction_id == journal.active() == local
        assert c.current_native_sample() is previous
        assert c.session_stop.target() == current["stop_target"] is not None

        stale = refresh_for_read(c, published)
        assert stale["power_w"] is None and stale["charging_session_open"] is None
        assert stale["native_age_seconds"] is None and stale["stop_target"] is None

        fresh = refresh_for_read(c, dict(await healthy(c), running=True, certificate_remaining_seconds=86400))
        assert fresh["power_w"] == 0 and fresh["charging_session_open"] is True
        assert fresh["stop_target"] == current["stop_target"]
        c.command(uuid.uuid4().hex, "pause", c.requests.intent().revision)
        await actual_stop(b, local)


# Intent: refuse an open audit when its two session reads disagree or a plan marker is malformed.
# Why: power and plan evidence must describe the same session before the proxy can use them together.
@pytest.mark.parametrize(
    ("change", "error"),
    [
        ("transaction", StaleEvidenceError),
        ("closed", StaleEvidenceError),
        ("plan", StaleEvidenceError),
        ("invalid-marker", NativeContentError),
        ("null-marker", NativeContentError),
        ("malformed-close", NativeContentError),
    ],
)
async def test_connected_open_sample_rechecks_session_and_plan(
    tmp_path, tls, unused_tcp_port, monkeypatch, change, error
):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, j, peer = b.controller, b.session.journal, b.rig.peer
        local = await positive_flow(b, "daily")
        await healthy(c)
        read = peer.native
        session_reads = 0

        # Simulate malformed markers or a session change between the audit's two reads.
        def native(key):
            nonlocal session_reads
            result = read(key)
            if key == "SESSION":
                session_reads += 1
                session = result["saveData"]["sessionList"][0]
                if change in ("invalid-marker", "null-marker"):
                    session["_setPlanId"] = "9" if change == "invalid-marker" else None
                elif session_reads == 2:
                    if change == "plan":
                        session["_setPlanId"] = 10
                    else:
                        session["_transactionId"] = local + 1 if change == "transaction" else -1
                        if change == "malformed-close":
                            session["_setPlanId"] = None
            return result

        with monkeypatch.context() as transition:
            transition.setattr(peer, "native", native)
            with pytest.raises(error, match="native session"):
                await c.native.read()
        assert session_reads == 2 and j.active() == local
        assert not c.native.status()["native_limit_freshly_verified"]
        assert (await healthy(c))["power_w"] == 1440


# Intent: preserve the cause of a native inventory or history refusal through the connected parser.
# Why: recovery diagnostics need to identify which evidence failed validation.
@pytest.mark.parametrize(("key", "stage"), [("SMART", "resources"), ("TRANSACTIONS", "history")])
async def test_connected_parsing_preserves_native_error_stage(tmp_path, tls, unused_tcp_port, monkeypatch, key, stage):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        read = b.rig.peer.native

        # Alter only the selected native response and retain the rest of the audit fixture.
        def native(field):
            result = read(field)
            if field == key:
                if key == "TRANSACTIONS":
                    return {}
                profiles = result["conn0"]["ChargePointMaxProfile"]
                profiles.append(copy.deepcopy(profiles[0]))
            return result

        with monkeypatch.context() as invalid:
            invalid.setattr(b.rig.peer, "native", native)
            with pytest.raises(NativeContentError) as failure:
                await b.controller.native.read()
        assert failure.value.stage == stage
        assert (await healthy(b.controller))["owner_control_enabled"]


# Intent: refuse Start and current selection after a newer native audit finds an open session.
# Why: the journal and the previous periodic sample can still agree that the charger is idle.
async def test_newer_open_audit_blocks_current_and_start_admission(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, j, firmware = b.controller, b.session.journal, b.rig.bench.firmware
        await healthy(c)
        previous = c.current_admission_sample()
        assert previous is not None and not previous.physical.transaction_open
        try:
            firmware.active = 9000111
            assert (await c.native.read()).physical.transaction_open and j.active() is None
            assert c.current_native_sample() is previous and c.current_admission_sample() is None
            intent = c.requests.intent()
            for action, extra in (("start", {}), ("set_current", {"current_a": 16})):
                request = uuid.uuid4().hex
                with pytest.raises(RecoveryRequiredError, match="fresh idle authority"):
                    c.command(request, action, intent.revision, **extra)
                assert c.requests.receipt(request)["state"] == "not_found"
            assert c.requests.intent() == intent and not starts(b.rig)
        finally:
            firmware.active = None
        await healthy(c)
        assert c.current_admission_sample() is not None


# Intent: expire cached native proof after suspend using the boot clock.
# Why: wall time can be reset on resume, while the monotonic clock used for running time excludes suspend.
async def test_live_status_expires_native_proof_across_suspend(tmp_path, tls, unused_tcp_port, monkeypatch):
    elapsed = 1000.0
    monkeypatch.setattr(native_bounded_handover, "host_boottime", lambda: elapsed)
    monkeypatch.setattr(trial_handover_evidence, "host_boottime", lambda: elapsed)
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c = b.controller
        published = dict(await healthy(c), running=True, certificate_remaining_seconds=86400)
        current = refresh_for_read(c, published)
        assert current["healthy"] and current["normal_start_ready"]
        assert c.native.status()["native_limit_freshly_verified"]
        elapsed += 60
        stale = refresh_for_read(c, published)
        assert not stale["local_healthy"] and not stale["normal_start_ready"] and not stale["can_start"]
        assert stale["native_age_seconds"] is None
        assert not c.native.status()["native_limit_freshly_verified"]


# Intent: record a genuine Stop when the optional tag cache cannot be read.
# Why: an optional authorization detail must never keep a closed session open in the journal.
async def test_stop_records_closure_when_tag_cache_read_fails(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        journal = b.session.journal
        local = await positive_flow(b, "daily")
        refused = False

        # Leave the real STOP transaction writable; fail only the optional tag lookup.
        def authorize(action, table, column, database, trigger):
            nonlocal refused
            if action == sqlite3.SQLITE_READ and (table, column) == ("auth_info", "info"):
                refused = True
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        journal.db.set_authorizer(authorize)
        try:
            reply = await b.rig.bench.call(
                b.charger,
                "daily-tagged-stop",
                "StopTransaction",
                {"transactionId": local, "timestamp": START["timestamp"], "meterStop": 1100, "idTag": "NATIVE_TIMER"},
            )
            assert refused and reply[0] == 3 and journal.active() is None
            b.rig.peer.permission_enabled = False
            b.rig.bench.cp, b.rig.bench.connection = "B", "Plug"
        finally:
            journal.db.set_authorizer(None)
        await until(lambda: journal.next_delivery() is None)


# Intent: a strict native observation after validation but before wiring a Start invalidates that dispatch.
# Why: later evidence must win even while connection, control ticket and user intent are unchanged.
async def test_send_rechecks_native_validation_after_new_strict_refusal(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, peer = b.controller, b.session.gateway.charger
        await healthy(c)
        validate = peer.validate_send
        assert validate is not None
        refused = False

        # Deliver one real contradictory sample after the original native validation completes.
        async def validation(action, body):
            nonlocal refused
            result = await validate(action, body)
            if action == "RemoteStartTransaction":
                with monkeypatch.context() as native:
                    native.setitem(b.rig.peer.configuration, "maxOutCurrent0", "31")
                    with pytest.raises(SecurityError):
                        await c.native.read()
                    assert c.native.last_verified_at == 0
                refused = True
            return result

        monkeypatch.setattr(peer, "validate_send", validation)
        identifier = uuid.uuid4().hex
        c.command(identifier, "start", c.requests.intent().revision)
        await c.charging.settle()
        assert refused and not starts(b.rig)


# Intent: a native output limit above the selected current invalidates an otherwise healthy active session.
# Why: zero or low vehicle draw cannot confirm the ceiling the charger reports for its output.
async def test_active_native_output_limit_must_match_selected_current(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with commissioned(tmp_path, tls, unused_tcp_port, monkeypatch, 16) as b:
        c = b.controller
        await positive_flow(b, "daily")
        assert (await healthy(c))["station_ceiling_a"] == 16
        original = b.rig.peer.native

        # Keep the actual profile and draw unchanged while the independent reader reports a higher output limit.
        def higher_limit(key):
            value = original(key)
            if key == "CONNECTOR":
                value[0]["outLimit"] = 240
            return value

        monkeypatch.setattr(b.rig.peer, "native", higher_limit)
        status = await c.tick()
        assert status["state"] == "degraded" and c.native.last_verified_at == 0


# Intent: a later independent failed native audit withdraws the earlier healthy dashboard sample immediately.
# Why: a known configuration contradiction cannot coexist with a fresh-looking control or power reading.
async def test_strict_native_refusal_revokes_status_before_next_poll(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c = b.controller
        published = dict(await healthy(c), running=True, certificate_remaining_seconds=86400)
        with monkeypatch.context() as configuration:
            configuration.setitem(b.rig.peer.configuration, "maxOutCurrent0", "31")
            with pytest.raises(SecurityError):
                await c.native.read()
            assert c.native.last_verified_at == 0 and c.latest_native is not None
            status = refresh_for_read(c, published)
            assert not status["healthy"] and not status["owner_control_enabled"]
            assert status["power_w"] is None and not status["can_start"]
        assert (await healthy(c))["owner_control_enabled"]


# Intent: a refused Start report immediately withdraws stale health from before the station profile changed.
# Why: the profile-only observation can prove the old sample invalid without a second supervision poll.
async def test_reported_start_ceiling_refusal_revokes_status(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, journal = b.controller, b.session.journal
        published = dict(await healthy(c), running=True, certificate_remaining_seconds=86400)
        assert refresh_for_read(c, published)["healthy"]
        b.rig.bench.firmware.profiles.pop(HUB_PROFILE_ID)
        result = await b.rig.bench.call(
            b.charger, uuid.uuid4().hex, "StartTransaction", START | {"idTag": "NATIVE_TIMER"}
        )
        assert result[0] == 4 and journal.active() is None
        latest = refresh_for_read(c, published)
        assert c.native.last_verified_at == 0
        assert not latest["healthy"] and not latest["owner_control_enabled"] and not latest["can_start"]


# Intent: the same actual native sample can expire at observed's final Pause check without ending supervision.
# Why: moving the check must keep genuine pending Stop debt and withhold healthy publication of stale evidence.
@pytest.mark.parametrize("source", ["local", "cloud"])
async def test_observed_recheck_expires_inside_supervision(tmp_path, tls, unused_tcp_port, monkeypatch, source):
    stop_seen, release_ack = asyncio.Event(), asyncio.Event()
    targets = set()
    vendor = Bench.vendor

    class GateConnection:
        # Delegate all non-gated transport details to the real websocket.
        def __init__(self, connection):
            self.connection = connection

        # Observe only real Stop frames received by the independent cloud.
        def __aiter__(self):
            # Keep the original wire stream intact while identifying the one held Stop reply.
            async def frames():
                async for raw in self.connection:
                    frame = json.loads(raw)
                    if frame[0] == 2 and frame[2] == "StopTransaction":
                        targets.add(frame[1])
                        stop_seen.set()
                    yield raw

            return frames()

        # Withhold only its actual correlated successful acknowledgement.
        async def send(self, raw):
            frame = json.loads(raw)
            if frame[0] == 3 and frame[1] in targets:
                async with asyncio.timeout(8):
                    await release_ack.wait()
            await self.connection.send(raw)

    # Keep the original independent cloud responsible for every reply body.
    async def gated_vendor(bench, connection):
        await vendor(bench, GateConnection(connection))

    monkeypatch.setattr(Bench, "vendor", gated_vendor)
    try:
        async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, duration=60, startup=60) as b:
            c, j, g = b.controller, b.session.journal, b.session.gateway
            # Increase only the fake transport budget, BEFORE the Stop call is allocated.
            old_timeout = g.vendor.timeout
            g.vendor.timeout = 6
            try:
                identifier = uuid.uuid4().hex
                c.command(identifier, "start_test" if source == "local" else "arm_cloud_test", 0)
                if source == "local":
                    await c.charging.settle()
                else:
                    await owner_start(b)
                local = await positive_flow(b, source)
                await healthy(c)
                lease = c.charging.lease
                assert lease is not None and not lease.normal
                assert c.charging.state()["state"] == "charging"
                # Existing live-deadline pattern: the real independent task owns Pause/zero/Stop.
                lease.deadline = time.monotonic() - 1
                c.charging.changed.set()
                await asyncio.wait_for(b.rig.bench.remote_stop.wait(), 3)
                assert c.charging.state()["state"] == "stopping"
                assert c.requests.intent().mode == "paused" and c.charging.lease is lease
                reply = await b.rig.bench.call(
                    b.charger,
                    uuid.uuid4().hex,
                    "StopTransaction",
                    {"transactionId": local, "timestamp": START["timestamp"], "meterStop": 1100},
                )
                assert reply[0] == 3
                b.rig.peer.permission_enabled = False
                await asyncio.wait_for(stop_seen.wait(), 3)
                if c.pause_task is not None:
                    await asyncio.wait_for(asyncio.shield(c.pause_task), 3)
                await until(lambda: not g.charger._pending and not g.controls._operations)
                pending = j.next_delivery()
                assert j.active() is None and pending is not None and pending.action == "StopTransaction"
                assert pending.state not in ("ambiguous", "rejected") and g.vendor._pending
                assert targets and not release_ack.is_set() and not j.get("managed_control_fault")
                assert c.charging.lease is lease and c.charging.state()["state"] == "stopping"
                assert b.rig.bench.firmware.active is None and b.rig.bench.firmware.effective_limit() == 0
                # Do NOT call healthy()/tick()/actual_stop() between this prefix and the target tick.
                intent, receipt = c.requests.intent(), copy.deepcopy(c.requests.receipt(identifier))
                latest, unavailable = c.latest_native, c.native_unavailable
                assert unavailable == 0
                start_count = len(starts(b.rig))
                wire = len(b.rig.bench.device_calls)
                seen_tick, seen_observed, mismatches = [], [], []
                offset = 0.0
                real_now = time.time
                fresh_code = trial_evidence.Evidence.require_fresh.__code__
                pause_code = type(c).require_paused.__code__
                tick_code = type(c)._tick.__code__
                supervise_code = type(c)._accept_supervision.__code__
                observed_code = type(c.charging).observed.__code__

                # Supply wall time only; inspect real call/sample identity without replacing a validator.
                def scoped_time():
                    nonlocal offset
                    now = real_now()
                    fresh = sys._getframe(1)
                    node = pause = caller = None
                    try:
                        if fresh.f_code is not fresh_code or fresh.f_locals.get("max_age") != 5:
                            return now + offset
                        node = fresh
                        has_tick = False
                        while node is not None:
                            if node.f_code is tick_code and node.f_locals.get("self") is c:
                                has_tick = True
                            if node.f_code is pause_code and node.f_locals.get("self") is c:
                                pause = node
                            node = node.f_back
                        if pause is None or not has_tick:
                            return now + offset
                        caller = pause.f_back
                        native = pause.f_locals.get("native")
                        physical = fresh.f_locals.get("self")
                        if native is None or native.physical is not physical:
                            return now + offset
                        sample = (id(native), id(physical), physical.observed_at)
                        if caller is not None and caller.f_code is supervise_code and caller.f_locals.get("self") is c:
                            seen_tick.append((sample, now + offset - physical.observed_at))
                        elif (
                            caller is not None
                            and caller.f_code is observed_code
                            and caller.f_locals.get("self") is c.charging
                        ):
                            matches = (
                                len(seen_tick) == 1
                                and sample == seen_tick[0][0]
                                and c.charging.lease is lease
                                and not seen_observed
                            )
                            if matches:
                                offset = 6.0
                            else:
                                mismatches.append(sample)
                            seen_observed.append((sample, now + offset - physical.observed_at))
                        return now + offset
                    finally:
                        # Never retain frame objects in the witness data.
                        del fresh, node, pause, caller

                escaped = status = None
                # Scope only this module NAME; never patch the shared time.time function.
                with monkeypatch.context() as clock_patch:
                    clock_patch.setattr(
                        trial_evidence, "time", SimpleNamespace(time=scoped_time, monotonic=time.monotonic)
                    )
                    try:
                        status = await c.tick()
                    except StaleEvidenceError as error:
                        escaped = error
                # The clock is real again BEFORE any further awaits/new native observations.
                assert len(seen_tick) == len(seen_observed) == 1 and not mismatches
                assert seen_tick[0][0] == seen_observed[0][0]
                assert 0 <= seen_tick[0][1] <= 5 < seen_observed[0][1] and offset == 6
                assert c.charging.lease is lease and c.charging.state()["state"] == "stopping"
                assert c.requests.intent() == intent and c.requests.receipt(identifier) == receipt
                assert not release_ack.is_set() and j.next_delivery().action == "StopTransaction"
                assert b.rig.bench.firmware.effective_limit() == b.rig.bench.firmware.current == 0
                assert len(starts(b.rig)) == start_count
                assert not any(
                    f[2] in ("RemoteStartTransaction", "RemoteStopTransaction") for f in b.rig.bench.device_calls[wire:]
                )
                # This exact assertion is RED on old code, AFTER proving the target boundary fired.
                assert escaped is None, "real observed StaleEvidenceError escaped the controller tick"
                assert status["state"] == "degraded" and status["fault"] == "native_observation_unavailable"
                assert status["owner_control_enabled"] is False
                assert c.native_unavailable == unavailable + 1 and c.latest_native is latest
                assert j.get("managed_native_failure")["type"] == "StaleEvidenceError"
                release_ack.set()
                await until(lambda: j.next_delivery() is None and not g.vendor._pending)
                assert (await healthy(c))["local_hold_verified"]
                assert c.charging.state()["state"] == "completed" and c.charging.lease is None
                assert c.requests.receipt(identifier) == receipt and c.requests.intent() == intent
                assert b.rig.bench.firmware.effective_limit() == 0 and len(starts(b.rig)) == start_count
            finally:
                # Also runs on old/red failure, before ready() closes its real peers.
                release_ack.set()
                g.vendor.timeout = old_timeout
    finally:
        release_ack.set()


# Intent: ordinary idle and paused checks do not rewrite a digest they already recorded.
# Why: a refusal of a redundant write cannot stop supervision of the same verified charger state.
@pytest.mark.parametrize("paused", [False, True])
async def test_unchanged_inventory_recheck_does_not_need_a_write(tmp_path, tls, unused_tcp_port, monkeypatch, paused):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, j = b.controller, b.session.journal
        if paused:
            c.command(uuid.uuid4().hex, "pause", c.requests.intent().revision)
        verified = await healthy(c)
        assert verified["local_hold_verified"] is paused
        assert j.db.execute("SELECT observed_digest FROM trial_resources WHERE key='profile:7001'").fetchone()[0]
        j.db.execute(
            "CREATE TEMP TRIGGER refuse_same_digest BEFORE UPDATE OF observed_digest ON trial_resources "
            "WHEN OLD.observed_digest IS NEW.observed_digest "
            "BEGIN SELECT RAISE(ABORT,'same observation needs no write'); END"
        )
        try:
            status = await c.tick()
            assert status["state"] == "healthy" and status["local_hold_verified"] is paused
        finally:
            j.db.execute("DROP TRIGGER refuse_same_digest")


# Intent: a wall-clock correction cannot restore an expired Stop target or allow its waiting worker to send.
# Why: the exact session must have a current periodic reading even if an auxiliary read confirms the same session.
@pytest.mark.parametrize("queued", [False, True], ids=["admission", "dispatch"])
async def test_expired_session_stop_sample_stays_expired_after_wall_rebase(
    tmp_path, tls, unused_tcp_port, monkeypatch, queued
):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as b:
        c, j = b.controller, b.session.journal
        local = await positive_flow(b, "daily")
        elapsed = 0
        clock = SimpleNamespace(time=time.time, monotonic=lambda: time.monotonic() + elapsed)
        for module in (managed_view, native_bounded_handover, trial_handover_evidence):
            monkeypatch.setattr(module, "time", clock)
        published = dict(await healthy(c), running=True, certificate_remaining_seconds=86400)
        target = refresh_for_read(c, published)["stop_target"]
        assert target is not None
        intent = c.requests.intent()
        request = uuid.uuid4().hex

        # Let both clocks age, then correct only the wall clock.
        def rebase() -> None:
            nonlocal elapsed
            elapsed += 16
            clock.time = lambda: time.time() + elapsed
            assert refresh_for_read(c, published)["stop_target"] is None
            clock.time = time.time
            view = refresh_for_read(c, published)
            assert view["native_age_seconds"] is None
            assert view["stop_target"] is None

        if queued:
            gate = b.session.gateway.charger.gate
            async with gate.enter(10):
                assert c.command(request, "stop_session", intent.revision, target=target)["state"] == "accepted"
                await asyncio.wait_for(gate.restrictive_waiting.wait(), 3)
                rebase()
            assert c.session_stop.worker is not None
            await asyncio.wait_for(c.session_stop.worker, 3)
            assert c.requests.receipt(request)["result"]["classification"] == "stop_not_sent"
        else:
            rebase()
            with pytest.raises(RecoveryRequiredError, match="current verified session"):
                c.command(request, "stop_session", intent.revision, target=target)
            assert c.requests.receipt(request)["state"] == "not_found"
        assert not b.rig.bench.remote_stop.is_set() and not j.outcomes.session_stop_dispatched(local)

        observe = c.native.observe

        # Let the sample's elapsed lifetime pass before returning the real reading.
        async def slow_observation():
            nonlocal elapsed
            sample = await observe()
            elapsed += 16
            return sample

        with monkeypatch.context() as reader:
            reader.setattr(c.native, "observe", slow_observation)
            with pytest.raises(StaleEvidenceError):
                await c.native.read()
            assert not c.native.session_stop_verified(local)
        await c.native.read()
        assert c.native.session_stop_verified(local)
        assert refresh_for_read(c, published)["stop_target"] is None
        published = dict(await healthy(c), running=True, certificate_remaining_seconds=86400)
        assert refresh_for_read(c, published)["stop_target"] == target
        request = uuid.uuid4().hex
        c.command(request, "stop_session", intent.revision, target=target)
        await until(lambda: j.outcomes.accepted_stop(local))
        await report_actual_stop(b, local)
        assert c.requests.intent() == intent

        # The saved report also needs a current independent closure sample before the receipt completes.
        closure = await c.native.read(closed=True)
        elapsed += 6
        c.session_stop.observed(closure)
        assert c.requests.receipt(request)["state"] == "running"
        await healthy(c)
        assert c.requests.receipt(request)["state"] == "completed"


# Intent: withdraw expired readings and positive requests across a wall-clock correction.
# Why: a recently displayed idle reading can outlive its verification window.
@pytest.mark.parametrize("action", ["start", "set_current"])
async def test_expired_idle_sample_cannot_restore_live_authority(tmp_path, tls, unused_tcp_port, monkeypatch, action):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as rig:
        c = rig.controller
        elapsed = 0
        clock = SimpleNamespace(time=time.time, monotonic=lambda: time.monotonic() + elapsed)
        for module in (managed_view, native_bounded_handover, trial_handover_evidence):
            monkeypatch.setattr(module, "time", clock)
        published = dict(await healthy(c), running=True, certificate_remaining_seconds=86400)
        view = refresh_for_read(c, published)
        assert view["healthy"] and view["can_start"] and view["can_set_current"]
        request = uuid.uuid4().hex
        revision = c.requests.intent().revision
        fields = {"current_a": 16} if action == "set_current" else {}

        elapsed = 16
        clock.time = lambda: time.time() + elapsed
        assert not refresh_for_read(c, published)["healthy"]
        clock.time = time.time
        view = refresh_for_read(c, published)
        assert view["power_w"] is None and view["charging_session_open"] is None
        assert not view["healthy"] and not view["owner_control_enabled"]
        assert not view["can_start"] and not view["can_set_current"]
        with pytest.raises(RecoveryRequiredError, match="fresh idle authority"):
            c.command(request, action, revision, **fields)
        assert c.requests.receipt(request)["state"] == "not_found"

        published = dict(await healthy(c), running=True, certificate_remaining_seconds=86400)
        view = refresh_for_read(c, published)
        assert view["healthy"] and view["can_start"] and view["can_set_current"]


# Intent: retire the previous periodic sample when the same socket reports a new Boot.
# Why: an auxiliary native audit cannot restore the earlier Boot's displayed or admitted authority.
async def test_periodic_idle_sample_is_scoped_to_its_boot(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with adjustable(tmp_path, tls, unused_tcp_port, monkeypatch) as rig:
        c = rig.controller
        await healthy(c)
        previous = c.current_native_sample()
        assert previous is not None
        assert c.native.status()["native_limit_freshly_verified"]

        reply = await rig.rig.bench.call(rig.charger, "new-boot-before-next-poll", "BootNotification", BOOT)
        assert reply[0] == 3
        assert not c.native.status()["native_limit_freshly_verified"]
        await c.native.read()
        assert c.native.last_verified_at != 0 and c.latest_native is previous
        assert c.current_native_sample() is c.current_admission_sample() is None

        await healthy(c)
        assert c.current_native_sample() is c.latest_native and c.latest_native is not previous


# Intent: keep old daily schedule evidence expired across a wall-clock correction.
# Why: continuing the daily at the previous limit requires fresh evidence for that exact session.
async def test_daily_evidence_stays_expired_after_wall_rebase(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as rig:
        c = rig.c
        c.command(uuid.uuid4().hex, "start", c.requests.intent().revision)
        await c.charging.settle()
        local = await rig.start_plan(9)
        elapsed = 0
        clock = SimpleNamespace(time=time.time, monotonic=lambda: time.monotonic() + elapsed)
        for module in (native_bounded_handover, trial_handover_evidence):
            monkeypatch.setattr(module, "time", clock)
        await healthy(c)
        assert c.charging.current_daily(local)

        elapsed = 6
        clock.time = lambda: time.time() + elapsed
        assert not c.charging.current_daily(local)
        clock.time = time.time
        assert not c.charging.current_daily(local)
        await c.native.read()
        assert c.charging.current_daily(local)


# Intent: Return with expired evidence remains unsent even after the wall clock makes the sample appear recent.
# Why: approval at validation cannot outlive the physical evidence when the RPC is recorded and dispatched.
async def test_return_send_rechecks_elapsed_lifetime(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as rig:
        c, bench = rig.controller, rig.rig.bench
        c.command(uuid.uuid4().hex, "pause", c.requests.intent().revision)
        assert (await healthy(c))["local_hold_verified"]
        peer = rig.session.gateway.charger
        validate = peer.validate_send
        assert validate is not None
        elapsed = 0

        # Expire the sample between the genuine asynchronous validation and its synchronous final guard.
        async def validate_before_clock_correction(action, payload):
            nonlocal elapsed
            guard = await validate(action, payload)
            if action == "SetChargingProfile" and profile_projection(payload)["limit"] > 0:
                assert callable(guard)
                elapsed += 6
            return guard

        request, revision = uuid.uuid4().hex, c.requests.intent().revision
        assert c.command(request, "app_control", revision)["state"] == "accepted"
        first = len(bench.received_limits)
        with monkeypatch.context() as clock_patch:
            clock = SimpleNamespace(time=time.time, monotonic=lambda: time.monotonic() + elapsed)
            for module in (native_bounded_handover, trial_handover_evidence):
                clock_patch.setattr(module, "time", clock)
            clock_patch.setattr(peer, "validate_send", validate_before_clock_correction)
            await c.return_requested(request, revision)
        assert elapsed == 6
        assert all(limit == 0 for limit in bench.received_limits[first:])
        assert bench.firmware.effective_limit() == 0
        assert c.requests.receipt(request)["result"] == {"classification": "return_not_sent"}
        assert not rig.session.journal.fault.latched()

        fresh = uuid.uuid4().hex
        assert c.command(fresh, "app_control", revision)["state"] == "accepted"
        await c.return_requested(fresh, revision)
        assert c.requests.receipt(fresh)["state"] == "completed" and bench.firmware.effective_limit() == 6


# Intent: an unrelated daily session needs the latest fresh evidence to stay above zero when a timed test expires.
# Why: a stale or withdrawn observation cannot authorize leaving a daily session at its old current.
@pytest.mark.parametrize("lost_evidence", ["elapsed", "refused", "superseded"])
async def test_timed_expiry_rechecks_daily_evidence(tmp_path, tls, unused_tcp_port, monkeypatch, lost_evidence):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, startup=60, duration=10) as rig:
        c, bench = rig.controller, rig.rig.bench
        elapsed = 0
        clock = SimpleNamespace(time=time.time, monotonic=lambda: time.monotonic() + elapsed)
        for module in (native_bounded_handover, trial_handover_evidence):
            monkeypatch.setattr(module, "time", clock)

        c.command(uuid.uuid4().hex, "arm_cloud_test", c.requests.intent().revision)
        reply = await bench.call(rig.charger, "daily-test-expiry-authorize", "Authorize", {"idTag": "NATIVE_TIMER"})
        assert reply[2]["idTagInfo"]["status"] == "Accepted"
        local = await positive_flow(rig, "daily")
        assert (await healthy(c))["power_w"] == 1440
        charging = c.charging
        assert charging.source is not None and charging.source[0].is_fresh(15)
        cached = charging.source
        if lost_evidence == "elapsed":
            elapsed = 16
            assert not cached[0].is_fresh(15)
        elif lost_evidence == "refused":
            with monkeypatch.context() as configuration:
                configuration.setitem(rig.rig.peer.configuration, "maxOutCurrent0", "31")
                with pytest.raises(SecurityError):
                    await c.native.read()
            assert c.native.last_verified_at == 0 and cached[0].is_fresh(15)
        else:
            with monkeypatch.context() as correction:
                correction.setattr(
                    trial_evidence,
                    "time",
                    SimpleNamespace(time=lambda: cached[0].physical.observed_at, monotonic=time.monotonic),
                )
                newer = await c.native.read(closing_local=local, stop_only=True)
            assert newer is not cached[0] and c.native.last_verified_at == cached[0].physical.observed_at
            assert cached[0].is_fresh(15)
        assert charging.source is cached

        lease = charging.lease
        assert lease is not None and charging.timer is not None
        lease.deadline = time.monotonic() - 1
        charging.changed.set()
        await asyncio.wait_for(charging.timer, 3)
        assert c.pause_task is not None
        await asyncio.wait_for(c.pause_task, 3)
        assert c.requests.intent().mode == "paused" and bench.firmware.effective_limit() == 0
        assert rig.session.journal.active() == local and not bench.remote_stop.is_set()
