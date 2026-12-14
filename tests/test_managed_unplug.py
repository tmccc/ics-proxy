# Modified for the standalone iCS proxy repository.
"""Normal lead removal stays healthy without weakening initial admission or closed-zero native authority."""

from __future__ import annotations

import asyncio
import copy
import ssl
import time
import uuid
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from ics_proxy_core.engine import ordinary_recovery, recovery_control
from ics_proxy_core.engine.managed import ManagedController
from ics_proxy_core.engine.managed_sources import ORDINARY_HOLD
from ics_proxy_core.engine.ordinary_recovery import UNPLUGGED_STOP_GRACE
from ics_proxy_core.engine.recovery_contracts import Pending, Prerequisite
from ics_proxy_core.engine.security import SecurityError
from ics_proxy_core.engine.trial_handover_evidence import HandoverEvidence
from ics_proxy_core.engine.trial_session import TrialSession
from tests.charge_rig import ChargeRig, actual_stop, positive_flow, ready, report_actual_stop
from tests.handover_helpers import NativeVehiclePeer, crash
from tests.managed_rig import healthy, introduced, managed_bench, managed_session, starts
from tests.prototype_rig import BOOT, START
from tests.runtime_rig import until
from tests.test_managed_vendor_catchup import CatchupBench
from tests.test_native_bounded import IDENTITY, native, spec
from tests.test_ordinary_recovery import close_session
from tests.tls_support import tls as tls


# Model the actual idle native pilot and connection pair while retaining independent measurements and history.
def unplugged(route: str = "trial", user: int = 6) -> HandoverEvidence:
    evidence = native(route, user)
    return replace(evidence, physical=replace(evidence.physical, cp="A", connection="Unplug"))


# Intent: explicit unplugged validation accepts closed, zero evidence at 6 A on either supported route.
# Why: cable removal and restoration need this evidence without weakening default admission or the bounded 32 A check.
def test_unplugged_option_is_narrow_and_defaults_to_strict_connected_contract() -> None:
    policy, evidence = spec(), unplugged()
    with pytest.raises(SecurityError):
        policy.require(evidence, IDENTITY, "trial")
    policy.require(evidence, IDENTITY, "trial", allow_unplugged=True)
    policy.require(evidence, IDENTITY, "trial", closed=True, allow_unplugged=True)
    with pytest.raises(SecurityError):
        policy.require_admission(evidence, IDENTITY)
    with pytest.raises(SecurityError):
        policy.require(unplugged("original"), IDENTITY, "original", closed=True)
    policy.require(unplugged("original"), IDENTITY, "original", closed=True, allow_unplugged=True)
    with pytest.raises(SecurityError):
        policy.require(unplugged("original", 32), IDENTITY, "original", user_a=32, allow_unplugged=True)


# Intent: the handover validator accepts unplugged original-route evidence only during cleanup.
# Why: ordinary managed operation must not borrow the option for returning the charger to its own backend.
async def test_managed_original_route_unplugged_check_requires_cleanup(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
) -> None:
    async with managed_bench(tmp_path, tls, unused_tcp_port) as rig:
        session = managed_session(rig)
        rig.bench.cp, rig.bench.connection = "A", "Unplug"
        evidence = await rig.prepared.observer.observe_handover()
        session.journal.phase.activate()
        with pytest.raises(SecurityError):
            session.native_bounded.require(evidence, route="original", closed=True)

        session.journal.phase.await_backend()
        session.native_bounded.require(evidence, route="original", closed=True)
        assert rig.bench.device_calls == []


# Intent: contradictory connection, open session, offered output or any measured phase power still fails closed.
# Why: an unplugged label alone cannot authorize release if actual physical evidence disagrees.
@pytest.mark.parametrize("fault", ["cp", "connection", "open", "current", "phase2", "power", "output"])
def test_unplugged_option_rejects_unsafe_or_inconsistent_evidence(fault: str) -> None:
    evidence = unplugged()
    if fault == "cp":
        evidence = replace(evidence, physical=replace(evidence.physical, cp="B"))
    elif fault == "connection":
        evidence = replace(evidence, physical=replace(evidence.physical, connection="Plug"))
    elif fault == "open":
        evidence = replace(
            evidence, physical=replace(evidence.physical, transaction_open=True, native_transaction_id=1777)
        )
    elif fault == "current":
        evidence = replace(evidence, currents_a=(0.1, 0, 0), physical=replace(evidence.physical, current_a=0.1))
    elif fault == "phase2":
        evidence = replace(evidence, currents_a=(0, 0.1, 0), physical=replace(evidence.physical, current_a=0.1))
    elif fault == "power":
        evidence = replace(evidence, powers_w=(1, 0, 0, 1), physical=replace(evidence.physical, power_w=1))
    else:
        evidence = replace(evidence, output_limit_a=6)
    with pytest.raises(SecurityError):
        spec().require(evidence, IDENTITY, "trial", allow_unplugged=True)


# Intent: several unplugged samples and reconnection remain healthy without any extra profile write or Start.
# Why: routine lead removal previously latched a fault after three otherwise safe native observations.
async def test_managed_unplug_and_replug_remain_healthy_without_control_commands(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with managed_bench(tmp_path, tls, unused_tcp_port) as rig:
        session = managed_session(rig)
        await session.start()
        controller = ManagedController(session)
        rig.route_to_trial()
        async with rig.charger(session) as charger:
            await introduced(rig, session, charger, "unplug-boot")
            assert (await healthy(controller))["vehicle_connected"]
            old_history = copy.deepcopy(rig.bench.history)
            old_limits = list(rig.bench.received_limits)
            rig.bench.cp, rig.bench.connection = "A", "Unplug"
            await rig.bench.call(
                charger,
                "unplug-status",
                "StatusNotification",
                {"connectorId": 1, "status": "Available", "errorCode": "NoError"},
            )
            for _ in range(5):
                status = await healthy(controller)
                assert not status["vehicle_connected"] and status["power_w"] == 0
                assert status["owner_control_enabled"] and status["station_ceiling_a"] == 6
            rig.bench.cp, rig.bench.connection = "B", "Plug"
            await rig.bench.call(
                charger,
                "replug-status",
                "StatusNotification",
                {"connectorId": 1, "status": "Preparing", "errorCode": "NoError"},
            )
            assert (await healthy(controller))["vehicle_connected"]
            assert session.journal.get("managed_control_fault") is None
            assert rig.bench.received_limits == old_limits and not starts(rig)
            assert rig.bench.history == old_history and session.journal.active() is None


# Intent: hold zero for an unplugged session until the charger closes it, with or without explicit Pause.
# Why: unresolved closure is a lifecycle prerequisite and must not latch an authority fault.
@pytest.mark.parametrize("owner_pause", [False, True])
async def test_unplugged_open_session_waits_then_owner_pause_closes_it(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    owner_pause: bool,
) -> None:
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as test:
        c, rig = test.controller, test.rig
        local = await positive_flow(test, "daily")
        assert (await healthy(c))["charging_session_open"]
        assert rig.bench.firmware.effective_limit() == 6
        intent = c.requests.intent()
        rig.bench.cp, rig.bench.connection = "A", "Unplug"
        rig.peer.paused, rig.peer.permission_enabled = True, False
        for _ in range(4):
            status = await c.tick()
            assert status["state"] == "reconciling" and not status["owner_control_enabled"]
            assert rig.bench.firmware.effective_limit() == 0
        assert c.requests.intent() == intent and c.session.journal.active() == local
        assert not rig.bench.remote_stop.is_set()
        assert c.session.journal.fault.read({}) == {}
        pending = await c.native.read_result()
        assert isinstance(pending, Pending) and pending.reason is Prerequisite.LIFECYCLE
        if owner_pause:
            c.command(uuid.uuid4().hex, "pause", intent.revision)
            assert (await actual_stop(test, local))["local_hold_verified"]
        else:
            rig.bench.cp, rig.bench.connection = "B", "Plug"
            assert (await c.tick())["state"] == "reconciling"
            assert rig.bench.firmware.effective_limit() == 0
            reply = await rig.bench.call(
                test.charger,
                uuid.uuid4().hex,
                "StopTransaction",
                {"transactionId": local, "timestamp": START["timestamp"], "meterStop": 1100},
            )
            assert reply[0] == 3
            rig.peer.paused = False
            rig.peer.plan_session = None
            await until(lambda: c.session.journal.next_delivery() is None)
            assert (await healthy(c))["owner_control_enabled"]
            assert c.requests.intent() == intent and not rig.bench.remote_stop.is_set()
        rig.bench.cp, rig.bench.connection = "B", "Plug"
        assert (await healthy(c))["vehicle_connected"]
        assert c.session.journal.fault.read({}) == {}
        assert not starts(rig)


class UnpluggedSessionPeer(NativeVehiclePeer):
    """Model the owned ceiling's effect on native offer and a separately changing native session."""

    retained_local: int | None = None

    # The connector and the active-session marker can change separately from the OCPP report.
    def native(self, key: str) -> Any:
        value = super().native(key)
        if key == "CONNECTOR":
            value[0]["offerCur"] = min(self.runtime_user, self.bench.firmware.effective_limit() * 10)
        elif key == "SESSION" and self.retained_local is not None:
            value["saveData"]["sessionList"][0]["_transactionId"] = self.retained_local
        return value


# Start a real mapped test session and observe the installed zero hold before advancing time.
async def hold_unplugged_session(test: ChargeRig, source: str = "daily") -> int:
    local = await positive_flow(test, source)
    assert (await healthy(test.controller))["charging_session_open"]
    test.rig.bench.cp, test.rig.bench.connection = "A", "Unplug"
    test.rig.peer.paused, test.rig.peer.permission_enabled = True, False
    status = await test.controller.tick()
    assert status["state"] == "reconciling" and not status["owner_control_enabled"]
    assert test.rig.bench.firmware.effective_limit() == 0
    assert test.session.journal.get(ORDINARY_HOLD)["reason"] == "unplugged_session_pending"
    assert not test.rig.bench.remote_stop.is_set()
    return local


# Age the existing hold without touching the independent native freshness clocks.
def expire_unplugged_grace(test: ChargeRig) -> None:
    journal = test.session.journal
    hold = journal.get(ORDINARY_HOLD)
    if "unplug_clock" in hold:
        hold["unplug_clock"]["observed"] -= UNPLUGGED_STOP_GRACE + 1
    else:
        hold["at_epoch"] = time.time() - UNPLUGGED_STOP_GRACE - 1
    journal.put(ORDINARY_HOLD, hold)


# Observe exact targets at the device boundary, including attempts the peer might reject.
def sent_stops(test: ChargeRig) -> list[int]:
    return [frame[3]["transactionId"] for frame in test.rig.bench.device_calls if frame[2] == "RemoteStopTransaction"]


# Intent: Step the recovery wall clock in both directions while measuring the unplug grace period.
# Why: A clock correction must neither shorten the wait nor keep the connector held indefinitely.
@pytest.mark.parametrize("step", [3600, -3600])
async def test_unplug_grace_tracks_elapsed_time(tmp_path, tls, unused_tcp_port, monkeypatch, step):
    elapsed = 100.0
    monkeypatch.setattr(recovery_control, "host_clock_epoch", lambda: "same-host")
    monkeypatch.setattr(recovery_control, "host_boottime", lambda: elapsed)
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer) as test:
        local = await hold_unplugged_session(test)
        journal = test.session.journal
        hold = journal.get(ORDINARY_HOLD)
        monkeypatch.setattr(ordinary_recovery, "time", SimpleNamespace(time=lambda: time.time() + step))
        for elapsed in (101.0, 114.999):
            await test.controller.tick()
            assert journal.get(ORDINARY_HOLD) == hold
            assert not sent_stops(test) and test.rig.bench.firmware.effective_limit() == 0
        for elapsed in (115.0, 116.0):
            await test.controller.tick()
            assert sent_stops(test) == [local] and journal.active() == local
            assert test.rig.bench.firmware.effective_limit() == 0 and not starts(test.rig)


# Intent: Check elapsed evidence across a process replacement, host reboot and legacy journal.
# Why: Only observations from the same clock can establish how long the connector was unplugged.
@pytest.mark.parametrize("clock", ["same", "reboot", "legacy", "unavailable"])
async def test_unplug_grace_survives_replacement(tmp_path, tls, unused_tcp_port, monkeypatch, clock):
    epoch, elapsed = "first-host", 100.0
    monkeypatch.setattr(recovery_control, "host_clock_epoch", lambda: epoch)
    monkeypatch.setattr(recovery_control, "host_boottime", lambda: elapsed)
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer) as initial:
        rig, j = initial.rig, initial.session.journal
        local = await hold_unplugged_session(initial)
        saved = j.get(ORDINARY_HOLD)
        if clock == "legacy":
            saved.pop("unplug_clock")
            saved["at_epoch"] -= 3600
            j.put(ORDINARY_HOLD, saved)
        await crash(initial.session)
        elapsed = 110.0
        if clock == "reboot":
            epoch = "new-host"
        if clock == "unavailable":
            monkeypatch.setattr(recovery_control, "host_boottime", lambda: None)
            monkeypatch.setattr(recovery_control, "time", SimpleNamespace(time=time.time, monotonic=lambda: elapsed))
        replacement = managed_session(rig)
        await replacement.start()
        c = ManagedController(replacement)
        async with rig.charger(replacement) as charger:
            restarted = ChargeRig(rig, replacement, c, charger)
            await introduced(rig, replacement, charger, "unplugged-grace-restart")
            await c.tick()
            assert not sent_stops(restarted)
            hold = replacement.journal.get(ORDINARY_HOLD)
            assert hold["at_epoch"] == saved["at_epoch"] and hold["closure_local"] == local
            deadline = 115.0 if clock == "same" else 125.0
            for elapsed in (114.0, deadline - 0.001):
                await c.tick()
                assert replacement.journal.get(ORDINARY_HOLD) == hold and not sent_stops(restarted)
            elapsed = deadline
            await c.tick()
            assert sent_stops(restarted) == [local] and rig.bench.firmware.effective_limit() == 0
            # Restore the native source freshness timebase before verifying the independent release.
            monkeypatch.setattr(recovery_control, "time", time)
            await report_actual_stop(restarted, local)
            rig.peer.plan_session = None
            assert (await healthy(c))["owner_control_enabled"] and not starts(rig)
            await replacement.close()


# Intent: one exact Stop after the grace period, with or without a subsequent plug-in.
# Why: acceptance and the journal report each leave the hold in place until independent evidence agrees.
@pytest.mark.parametrize("replugged", [False, True], ids=["still-unplugged", "replugged"])
async def test_unplugged_session_automatically_stops_exact_old_session(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    replugged: bool,
) -> None:
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer) as test:
        c, rig, journal = test.controller, test.rig, test.session.journal
        local = await hold_unplugged_session(test)
        assert journal.vendor_id(local) is not None
        intent = c.requests.intent()
        if replugged:
            rig.bench.cp, rig.bench.connection = "B", "Plug"
        expire_unplugged_grace(test)

        for _ in range(3):
            status = await c.tick()
            assert status["state"] == "reconciling" and not status["owner_control_enabled"]
            assert rig.bench.firmware.effective_limit() == 0
        assert sent_stops(test) == [local]
        assert journal.active() == local and c.requests.intent() == intent
        assert journal.outcomes.accepted_stop(local)

        assert isinstance(rig.peer, UnpluggedSessionPeer)
        rig.peer.retained_local = local
        await report_actual_stop(test, local)
        status = await c.tick()
        assert not status["owner_control_enabled"] and rig.bench.firmware.effective_limit() == 0
        assert journal.active() is None and sent_stops(test) == [local]

        rig.peer.retained_local = None
        rig.peer.plan_session = None
        status = await healthy(c)
        assert status["owner_control_enabled"] and status["station_ceiling_a"] == 6
        assert not status["charging_session_open"] and c.requests.intent() == intent
        assert journal.fault.read({}) == {} and sent_stops(test) == [local] and not starts(rig)


# Intent: close the exact unplugged session whether the cable is removed before or during the iCS outage.
# Why: local closure can be queued while restoring app authority still requires iCS to receive the real Stop report.
@pytest.mark.parametrize(
    ("unplug_during_outage", "manual_start"),
    [(False, False), (True, False), (False, True)],
    ids=["existing-unplug-hold", "unplug-while-offline", "mapped-manual-start"],
)
async def test_unplugged_session_stops_locally_and_waits_for_cloud_delivery(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    unplug_during_outage: bool,
    manual_start: bool,
) -> None:
    async with ready(
        tmp_path,
        tls,
        unused_tcp_port,
        monkeypatch,
        native_peer=UnpluggedSessionPeer,
        bench_type=CatchupBench,
        owner_tag="APP_OWNER" if manual_start else None,
    ) as test:
        c, rig, j = test.controller, test.rig, test.session.journal
        bench = rig.bench
        assert isinstance(bench, CatchupBench)
        if manual_start:
            request = uuid.uuid4().hex
            c.command(request, "start", c.requests.intent().revision)
            await c.charging.settle()
        if unplug_during_outage:
            local = await positive_flow(test, "daily")
            assert (await healthy(c))["charging_session_open"]
            await c.ordinary.hold("restricted_introduction")
            expire_unplugged_grace(test)
            assert j.get(ORDINARY_HOLD)["reason"] == "restricted_introduction"
            assert bench.firmware.effective_limit() == 0
        else:
            local = await hold_unplugged_session(test, "local" if manual_start else "daily")
        starts_before = len(starts(rig))
        assert starts_before == int(manual_start)
        if manual_start:
            assert c.requests.receipt(request)["state"] == "completed"
        vendor = j.vendor_id(local)
        assert vendor is not None
        intent = c.requests.intent()
        initial_hold_at = j.get(ORDINARY_HOLD)["at_epoch"]

        await bench.vendor_outage()
        await until(lambda: not test.session.runtime.vendor_registered)
        if unplug_during_outage:
            bench.cp, bench.connection = "A", "Unplug"
            rig.peer.paused, rig.peer.permission_enabled = True, False
        status = await c.tick()
        assert not status["cloud_connected"] and not status["owner_control_enabled"] and not sent_stops(test)
        hold = j.get(ORDINARY_HOLD)
        assert hold["reason"] == "unplugged_session_pending" and hold["closure_local"] == local
        if unplug_during_outage:
            assert hold["at_epoch"] > initial_hold_at

        expire_unplugged_grace(test)
        status = await c.tick()
        assert not status["owner_control_enabled"] and bench.firmware.effective_limit() == 0
        assert j.active() == local and j.outcomes.accepted_stop(local)
        assert sent_stops(test) == [local] and c.requests.intent() == intent

        await close_session(rig, test.session, test.charger, local, delivered=False)
        queued = j.next_delivery()
        assert queued is not None and (queued.action, queued.transaction, queued.state) == (
            "StopTransaction",
            local,
            "queued",
        )
        assert j.outcomes.stop_report_closed(local)
        status = await c.tick()
        assert not status["owner_control_enabled"] and bench.firmware.effective_limit() == 0

        bench.hold_stop = queued.payload["timestamp"]
        bench.vendor_available = True
        try:
            await asyncio.wait_for(bench.stop_waiting.wait(), 8)
            assert test.session.runtime.vendor_registered and j.next_delivery() == replace(queued, state="inflight")
            status = await c.tick()
            assert not status["owner_control_enabled"] and bench.firmware.effective_limit() == 0
        finally:
            bench.release_stop.set()

        await until(lambda: j.next_delivery() is None)
        status = await healthy(c)
        assert status["owner_control_enabled"] and status["station_ceiling_a"] == 6
        assert bench.firmware.effective_limit() == 6 and c.requests.intent() == intent
        assert [frame[3] for frame in bench.calls if frame[:3] == [2, queued.token, "StopTransaction"]] == [
            queued.payload | {"transactionId": vendor}
        ]
        assert sent_stops(test) == [local] and len(starts(rig)) == starts_before


# Intent: preserve app intent when an offline replacement Boot introduces an unplugged session or its queued Stop.
# Why: even the first verified unplug on the new Boot should start an exact grace period and allow eventual app release.
@pytest.mark.parametrize(
    "when_unplugged",
    ["before-outage", "on-replacement-startup", "on-replacement-boot", "on-first-owner-poll", "stop-already-queued"],
)
async def test_unplugged_session_stops_locally_after_offline_replacement_boot(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    when_unplugged: str,
) -> None:
    async with ready(
        tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer, bench_type=CatchupBench
    ) as initial:
        rig = initial.rig
        bench = rig.bench
        assert isinstance(bench, CatchupBench)
        unplug_after_crash = when_unplugged in ("on-replacement-startup", "on-replacement-boot", "on-first-owner-poll")
        if unplug_after_crash:
            local = await positive_flow(initial, "daily")
            assert (await healthy(initial.controller))["charging_session_open"]
            await initial.controller.ordinary.hold("restricted_introduction")
            expire_unplugged_grace(initial)
            before_unplug = initial.session.journal.get(ORDINARY_HOLD)
            assert before_unplug["reason"] == "restricted_introduction" and bench.firmware.effective_limit() == 0
        else:
            local = await hold_unplugged_session(initial)
        intent = initial.controller.requests.intent()
        await bench.vendor_outage()
        closed_before_boot = when_unplugged == "stop-already-queued"
        if closed_before_boot:
            await close_session(rig, initial.session, initial.charger, local, delivered=False)
            await initial.controller.tick()
        await crash(initial.session)
        if when_unplugged == "on-replacement-startup":
            bench.cp, bench.connection = "A", "Unplug"
            rig.peer.paused, rig.peer.permission_enabled = True, False

        replacement = managed_session(rig)
        await replacement.start()
        if when_unplugged == "on-replacement-boot":
            assert replacement.journal.get(ORDINARY_HOLD)["reason"] == "restricted_introduction"
            bench.cp, bench.connection = "A", "Unplug"
            rig.peer.paused, rig.peer.permission_enabled = True, False
        c, j, g = ManagedController(replacement), replacement.journal, replacement.gateway
        async with rig.charger(replacement) as charger:
            test = ChargeRig(rig, replacement, c, charger)
            assert (await bench.call(charger, "unplugged-offline-replacement", "BootNotification", BOOT))[0] == 3
            await until(lambda: g.controls.ready and c.native.introduced_epoch == g._charger_epoch)
            await until(lambda: replacement.runtime.status.vendor_failed_charger_epoch == g._charger_epoch)
            if when_unplugged == "on-first-owner-poll":
                assert not c.native.introduction_pending and j.get(ORDINARY_HOLD) == before_unplug
                bench.cp, bench.connection = "A", "Unplug"
                rig.peer.paused, rig.peer.permission_enabled = True, False
            status = await c.tick()
            assert not status["cloud_connected"] and not status["owner_control_enabled"]
            assert c.requests.intent() == intent and bench.firmware.effective_limit() == 0 and not sent_stops(test)
            if unplug_after_crash:
                hold = j.get(ORDINARY_HOLD)
                assert (hold["reason"], hold["closure_local"]) == ("unplugged_session_pending", local)
                assert hold["at_epoch"] > before_unplug["at_epoch"]
            expire_unplugged_grace(test)

            status = await c.tick()
            assert not status["cloud_connected"] and not status["owner_control_enabled"]
            assert c.requests.intent() == intent and bench.firmware.effective_limit() == 0
            expected_stops = [] if closed_before_boot else [local]
            assert sent_stops(test) == expected_stops
            if not closed_before_boot:
                assert j.active() == local and j.outcomes.accepted_stop(local)
                await close_session(rig, replacement, charger, local, delivered=False)
            assert j.outcomes.stop_report_closed(local)
            queued = j.next_delivery()
            assert queued is not None and queued.action == "StopTransaction" and queued.transaction == local
            status = await c.tick()
            assert not status["owner_control_enabled"] and bench.firmware.effective_limit() == 0
            assert c.requests.intent() == intent and sent_stops(test) == expected_stops and not starts(rig)
            bench.vendor_available = True
            await until(lambda: replacement.runtime.vendor_registered and j.next_delivery() is None)
            status = await healthy(c)
            assert status["owner_control_enabled"] and status["station_ceiling_a"] == 6
            assert c.requests.intent() == intent and sent_stops(test) == expected_stops and not starts(rig)
            await replacement.close()


# Intent: keep an explicit Pause accepted while an offline unplug probe is returning its evidence.
# Why: a delayed observation from the previous app intent cannot take control from the operator.
async def test_explicit_pause_supersedes_offline_unplug_probe(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with ready(
        tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer, bench_type=CatchupBench
    ) as initial:
        rig, c = initial.rig, initial.controller
        bench = rig.bench
        assert isinstance(bench, CatchupBench)
        local = await positive_flow(initial, "daily")
        assert (await healthy(c))["charging_session_open"]
        intent = c.requests.intent()
        await c.ordinary.hold("restricted_introduction")
        await bench.vendor_outage()
        await crash(initial.session)

        replacement = managed_session(rig)
        await replacement.start()
        c, j, g = ManagedController(replacement), replacement.journal, replacement.gateway
        async with rig.charger(replacement) as charger:
            test = ChargeRig(rig, replacement, c, charger)
            assert (await bench.call(charger, "owner-pause-replacement", "BootNotification", BOOT))[0] == 3
            await until(lambda: g.controls.ready and c.native.introduced_epoch == g._charger_epoch)
            await until(lambda: replacement.runtime.status.vendor_failed_charger_epoch == g._charger_epoch)
            hold = j.get(ORDINARY_HOLD)
            assert hold["reason"] == "restricted_introduction" and c.requests.intent() == intent
            bench.cp, bench.connection = "A", "Unplug"
            rig.peer.paused, rig.peer.permission_enabled = True, False
            observed, resume = asyncio.Event(), asyncio.Event()
            actual_read = c.native.read_result

            # Delay only the app-intent probe after it has observed the exact unplugged session.
            async def read_with_pause_gate(**kwargs: Any) -> HandoverEvidence | Pending:
                result = await actual_read(**kwargs)
                if kwargs.get("closing_local") == local and not observed.is_set():
                    assert isinstance(result, HandoverEvidence) and result.unplugged_session_at_zero
                    observed.set()
                    await resume.wait()
                return result

            monkeypatch.setattr(c.native, "read_result", read_with_pause_gate)
            poll = asyncio.create_task(c.tick())
            try:
                await asyncio.wait_for(observed.wait(), 5)
                c.command(uuid.uuid4().hex, "pause", intent.revision)
                pause_intent = c.requests.intent()
                assert pause_intent.mode == "paused" and pause_intent.revision == intent.revision + 1
            finally:
                resume.set()
                await poll

            assert c.requests.intent() == pause_intent and not c.requests.offline_pause_current(pause_intent)
            assert j.get(ORDINARY_HOLD) == hold and bench.firmware.effective_limit() == 0
            await asyncio.wait_for(bench.remote_stop.wait(), 5)
            await close_session(rig, replacement, charger, local, delivered=False)
            bench.vendor_available = True
            await until(lambda: replacement.runtime.vendor_registered and j.next_delivery() is None)
            status = await healthy(c)
            assert status["local_hold_verified"] and not status["owner_control_enabled"]
            assert c.requests.intent() == pause_intent and sent_stops(test) == [local] and not starts(rig)
            await replacement.close()


# Intent: verify that a later daily report can start and finish while the original hold remains at zero.
# Why: the original closure proof must still permit release when both sessions have closed.
async def test_unplugged_hold_releases_when_a_newer_daily_has_also_closed(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer) as test:
        c, rig, journal = test.controller, test.rig, test.session.journal
        original = await hold_unplugged_session(test)
        intent = c.requests.intent()
        rig.bench.cp, rig.bench.connection = "B", "Plug"
        expire_unplugged_grace(test)
        await c.tick()
        assert sent_stops(test) == [original]

        assert isinstance(rig.peer, UnpluggedSessionPeer)
        rig.peer.retained_local = original
        await report_actual_stop(test, original)
        assert not (await c.tick())["owner_control_enabled"]
        assert journal.get(ORDINARY_HOLD)["local"] is None
        rig.peer.retained_local = rig.peer.plan_session = None

        later = await positive_flow(test, "daily", call_id="later-daily-start", meter_start=1100)
        assert journal.get(ORDINARY_HOLD)["local"] == later and later > original
        assert rig.bench.firmware.effective_limit() == 0
        await close_session(rig, test.session, test.charger, later)
        rig.bench.cp, rig.bench.connection = "B", "Plug"
        rig.peer.plan_session = None
        assert journal.latest_mapped_stop(later)
        assert journal.outcomes.stop_report_closed(original)

        status = await healthy(c)
        assert status["station_ceiling_a"] == 6 and not status["charging_session_open"]
        assert journal.get(ORDINARY_HOLD)["closure_local"] == original
        assert c.requests.intent() == intent and sent_stops(test) == [original] and not starts(rig)


# Intent: a new process on a fresh charger Boot can settle the same closure without a second automatic Stop.
# Why: the previous process may have sent Stop even when its final observation never reached the journal.
async def test_unplugged_session_automatic_stop_is_not_repeated_after_restart(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer) as test:
        rig, first = test.rig, test.controller
        local = await hold_unplugged_session(test)
        intent = first.requests.intent()
        rig.bench.cp, rig.bench.connection = "B", "Plug"
        expire_unplugged_grace(test)
        await first.tick()
        assert sent_stops(test) == [local]
        assert test.session.journal.active() == local
        await first.charging.close()
        await crash(test.session)

        replacement = managed_session(rig)
        await replacement.start()
        recovered = ManagedController(replacement)
        async with rig.charger(replacement) as charger:
            restarted = ChargeRig(rig, replacement, recovered, charger)
            await introduced(rig, replacement, charger, "unplugged-stop-restart")
            for _ in range(3):
                status = await recovered.tick()
                assert not status["owner_control_enabled"] and rig.bench.firmware.effective_limit() == 0
            assert replacement.journal.active() == local
            assert sent_stops(restarted) == [local]
            await report_actual_stop(restarted, local)
            rig.peer.plan_session = None
            assert (await healthy(recovered))["owner_control_enabled"]
            assert recovered.requests.intent() == intent
            assert sent_stops(restarted) == [local] and not starts(rig)
            await replacement.close()


# Intent: fresh native evidence identifying another session cannot authorize the old automatic Stop.
# Why: reconnecting a vehicle can supersede the observation that started the grace period.
async def test_unplugged_session_automatic_stop_requires_same_native_session(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer) as test:
        c, rig, journal = test.controller, test.rig, test.session.journal
        local = await hold_unplugged_session(test)
        rig.bench.cp, rig.bench.connection = "B", "Plug"
        expire_unplugged_grace(test)

        assert isinstance(rig.peer, UnpluggedSessionPeer)
        rig.peer.retained_local = local + 1
        status = await c.tick()
        assert not status["owner_control_enabled"] and rig.bench.firmware.effective_limit() == 0
        assert not sent_stops(test) and journal.active() == local and not starts(rig)
        rig.peer.retained_local = None
        await rig.bench.call(
            test.charger,
            uuid.uuid4().hex,
            "StopTransaction",
            {"transactionId": local, "timestamp": START["timestamp"], "meterStop": 1100},
        )


# Intent: an already admitted managed service can restart, prove owned zero and release6 while the car is absent.
# Why: unattended process recovery must not depend on somebody physically reconnecting a charging lead.
async def test_managed_restart_while_unplugged_preserves_zero_proofs_and_never_starts(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with managed_bench(tmp_path, tls, unused_tcp_port) as rig:
        first = managed_session(rig)
        await first.start()
        controller = ManagedController(first)
        rig.route_to_trial()
        async with rig.charger(first) as charger:
            await introduced(rig, first, charger, "before-unplug-boot")
            await healthy(controller)
            allocation = copy.deepcopy(first.journal.get("trial_allocation"))
            history = copy.deepcopy(rig.bench.history)
            rig.bench.cp, rig.bench.connection = "A", "Unplug"
            assert not (await healthy(controller))["vehicle_connected"]
            await first.close()
        replacement = managed_session(rig)
        await replacement.start()
        recovered = ManagedController(replacement)
        before = len(rig.bench.received_limits)
        async with rig.charger(replacement) as charger:
            await introduced(rig, replacement, charger, "unplugged-replacement-boot")
            assert rig.bench.firmware.effective_limit() == 0
            assert rig.bench.received_limits[before:] and set(rig.bench.received_limits[before:]) == {0}
            status = await healthy(recovered)
            assert not status["vehicle_connected"] and status["owner_control_enabled"]
            assert status["phase"] == "active" and status["station_ceiling_a"] == 6
            assert replacement.journal.get("trial_allocation") == allocation
            assert replacement.journal.active() is None and rig.bench.history == history and not starts(rig)


# Intent: enabling ongoing unplugged monitoring never admits a fresh trial without its original connected proof.
# Why: this operational option must not bypass the independently tested commissioning transition.
async def test_managed_unplugged_fresh_admission_remains_blocked(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with managed_bench(tmp_path, tls, unused_tcp_port) as rig:
        rig.bench.cp, rig.bench.connection = "A", "Unplug"
        session = managed_session(rig)
        with pytest.raises(SecurityError):
            await session.start()
        assert session.runtime._server is None and rig.bench.device_calls == []


# Intent: the extra monitoring capability cannot be combined with assistant Start or an unrelated native mode.
# Why: every operational relaxation must remain explicit at construction rather than acquired by accident.
@pytest.mark.parametrize("bounded,local_start", [(True, True), (False, False)])
async def test_unplugged_option_requires_native_bounded_mode_and_disabled_local_start(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    bounded: bool,
    local_start: bool,
) -> None:
    async with managed_bench(tmp_path, tls, unused_tcp_port) as rig:
        message = "disabled local Start" if bounded else "explicit native bounded specification"
        with pytest.raises(SecurityError, match=message):
            TrialSession(
                rig.prepared,
                native_bounded=rig.spec if bounded else None,
                allow_local_start=local_start,
                allow_unplugged_native=True,
            )
        assert not rig.prepared.config.journal.exists()


# Intent: Interrupt the final unplug check with each competing owner transition.
# Why: A stale observation must never authorize a physical Stop.
@pytest.mark.parametrize("change", ["none", "pause", "closed", "fault", "shutdown", "boot", "hold"])
async def test_unplug_stop_rechecks_authority_after_native_read(tmp_path, tls, unused_tcp_port, monkeypatch, change):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer) as test:
        c, j = test.controller, test.session.journal
        local = await hold_unplugged_session(test)
        expire_unplugged_grace(test)
        read = c.native.read
        observed = False

        # Change authority between the native observation and the queued Stop.
        async def interrupt(**kwargs):
            nonlocal observed
            native = await read(**kwargs)
            if kwargs.get("stop_only") and not observed:
                observed = True
                if change == "pause":
                    c.command(uuid.uuid4().hex, "pause", c.requests.intent().revision)
                elif change == "closed":
                    await close_session(test.rig, test.session, test.charger, local)
                elif change == "fault":
                    c.fault("owner_control_or_delivery_uncertain")
                elif change == "shutdown":
                    c.request_stop()
                elif change == "boot":
                    j.put("boot", BOOT | {"firmwareVersion": "changed"})
                elif change == "hold":
                    j.put(ORDINARY_HOLD, j.get(ORDINARY_HOLD) | {"reason": "native_closure_pending"})
            return native

        with monkeypatch.context() as patch:
            patch.setattr(c.native, "read", interrupt)
            await c.ordinary.request_unplugged_stop(local)
        assert observed
        if change == "pause":
            await c.pause_task
        assert sent_stops(test) == ([local] if change in ("none", "pause") else [])
        assert ("closure_stop" in j.get(ORDINARY_HOLD, {})) == (change == "none")
        assert test.rig.bench.firmware.effective_limit() == 0


# Intent: a second mapped session unplugged during a previous closure gets its own full grace and one Stop.
# Why: the prior session's Stop cannot cover the later session or release the charger while it remains open.
async def test_new_mapped_unplug_during_earlier_hold(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch, native_peer=UnpluggedSessionPeer) as test:
        c, rig, j = test.controller, test.rig, test.session.journal
        original = await hold_unplugged_session(test)
        rig.bench.cp, rig.bench.connection = "B", "Plug"
        expire_unplugged_grace(test)
        await c.tick()
        assert sent_stops(test) == [original]
        rig.peer.retained_local = original
        await report_actual_stop(test, original)
        await c.tick()
        rig.peer.retained_local = rig.peer.plan_session = None
        later = await positive_flow(test, "daily", call_id="second-daily", meter_start=1100)
        await c.tick()
        assert j.outcomes.closing_report(original) and not j.outcomes.stop_report_closed(original)
        assert j.get(ORDINARY_HOLD)["closure_local"] == original and j.active() == later
        rig.bench.cp, rig.bench.connection = "A", "Unplug"
        rig.peer.paused, rig.peer.permission_enabled = True, False
        await c.tick()
        assert j.get(ORDINARY_HOLD)["closure_local"] == later
        assert rig.bench.firmware.effective_limit() == 0 and sent_stops(test) == [original]
        expire_unplugged_grace(test)
        for _ in range(3):
            await c.tick()
        assert sent_stops(test) == [original, later]
        assert j.active() == later and rig.bench.firmware.effective_limit() == 0 and not starts(rig)
        await close_session(rig, test.session, test.charger, later)
        rig.bench.cp, rig.bench.connection = "B", "Plug"
        rig.peer.plan_session = None
        assert (await healthy(c))["station_ceiling_a"] == 6
        assert j.outcomes.stop_report_closed(original) and j.outcomes.stop_report_closed(later)
