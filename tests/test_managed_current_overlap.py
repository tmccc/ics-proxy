# Modified for the standalone iCS proxy repository.
"""Failed idle selections retain their verified ceiling across independent daily-plan lifecycles."""

from __future__ import annotations

import asyncio
import copy
import sqlite3
import uuid
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime

import pytest

from ics_proxy_core.constants import HUB_PROFILE_ID
from ics_proxy_core.engine.managed import ManagedController
from ics_proxy_core.engine.recovery_contracts import FailureKind, GateDecision, Pending, Prerequisite
from ics_proxy_core.engine.rpc import UnavailableError
from tests.handover_helpers import crash
from tests.managed_rig import healthy, introduced, managed_session, starts
from tests.native_schedule_support import ZONE, timer_bench
from tests.prototype_rig import BOOT, START
from tests.runtime_rig import until
from tests.test_managed_boot_supersession import delay_reply
from tests.test_managed_schedule_unnumbered import unnumbered
from tests.test_native_read_supersession import OrderedNativePeer
from tests.tls_support import tls as tls

pytestmark = pytest.mark.asyncio


# Complete the independent one-off before selecting current, leaving only the original daily plan installed.


# Hold one actual native observation before or after the station has physically applied the requested increase.
@asynccontextmanager
async def interrupted_increase(b, applied):
    observe = b.c.native.observe
    entered, release = asyncio.Event(), asyncio.Event()

    # Keep native bytes genuine while controlling the ordering of the worker and a separate daily occurrence.
    async def delayed():
        snapshot = await observe()
        if not entered.is_set() and (
            not applied or b.device.effective_limit() == 32 and not b.session.gateway.controls._operations
        ):
            entered.set()
            await release.wait()
        return snapshot

    b.c.native.observe = delayed
    request = uuid.uuid4().hex
    b.c.command(request, "set_current", b.c.requests.intent().revision, current_a=32)
    try:
        await asyncio.wait_for(entered.wait(), 3)
        yield request, release
    finally:
        release.set()
        await b.c.current.settle()
        b.c.native.observe = observe


# Confirm real daily continuation and the next midnight through unchanged firmware plan fields and protocol events.
async def assert_daily_recovery(b, local, original, demand, prior_stops=()):
    identifier = b.session.journal.get("managed_current_change")["id"]
    receipt = b.c.requests.receipt(identifier)
    status = await healthy(b.c)
    after = b.c.requests.receipt(identifier)
    if receipt["state"] == "failed":
        assert after == receipt
    elif receipt["state"] == "uncertain":
        assert after["state"] == "failed"
        assert after["result"]["classification"] == "superseded_by_verified_overlap_recovery"
    assert b.c.requests.intent().mode == "app" and b.c.current.selected() == 6
    assert b.device.effective_limit() == status["station_ceiling_a"] == 6
    assert b.device.current == (6 if demand else 0)
    assert b.session.journal.active() == local and b.stops() == list(prior_stops)
    assert b.device.plans == {9: original} and not starts(b.rig)
    await b.close_transaction(local)
    await healthy(b.c)
    day = datetime.fromtimestamp(b.clock.now, ZONE)
    following = int(day.replace(hour=0, minute=0, second=0).timestamp()) + 86400
    next_local = await b.advance_idle_to(following)
    assert next_local not in (None, local) and (await healthy(b.c))["current_a"] == 6
    assert b.stops() == list(prior_stops) and b.device.plans == {9: original} and not starts(b.rig)


# Intent: all eight idle-increase overlaps preserve app intent, the old six-ampere selection and independent daily work.
# Why: a failed current request cannot acquire owner Pause authority over an independent daily session.
@pytest.mark.parametrize("applied", [False, True])
@pytest.mark.parametrize("demand", [False, True])
async def test_daily_interrupts_increase(tmp_path, tls, unused_tcp_port, monkeypatch, applied, demand):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        async with interrupted_increase(b, applied) as (request, release):
            local = await b.start_plan(9, demand=demand)
            await b.c.native.read()
            release.set()
        assert b.c.current.selected() == 6 and b.device.effective_limit() == 0 and not b.stops()
        assert b.c.requests.receipt(request)["state"] == "failed"
        await assert_daily_recovery(b, local, original, demand)


# Intent: an interrupted current selection can return to its previous limit when the commissioned Boot returns.
# Why: a changed Boot can retire the introduction revision after the audit, leaving current recovery in charge.
async def test_daily_current_recovery_reproves_introduction(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        c, g, j = b.c, b.session.gateway, b.session.journal
        async with interrupted_increase(b, True) as (request, release):
            local = await b.start_plan(9)
            await c.native.read()
            release.set()
        receipt = c.requests.receipt(request)
        intent = c.requests.intent()
        assert receipt["state"] == "failed" and j.current_change.read().recovering
        await until(lambda: j.vendor_id(local) is not None)
        vendor = j.vendor_id(local)

        await b.sock.close()
        await until(lambda: g.charger.sender is None)
        async with b.rig.charger(b.session) as charger:
            send, held, entered = delay_reply(monkeypatch, b.rig, charger, "SetChargingProfile")
            assert (await b.rig.bench.call(charger, "audited-boot", "BootNotification", BOOT))[0] == 3
            await asyncio.wait_for(entered.wait(), 3)
            epoch = g._charger_epoch
            assert c.native.audited_epoch == c.native.introduced_epoch == epoch
            assert c.native.introduced_revision == g.controls._revision

            changed = BOOT | {"firmwareVersion": "unapproved replacement"}
            assert (await b.rig.bench.call(charger, "unapproved-boot", "BootNotification", changed))[0] == 3
            mark = len(b.rig.bench.device_calls)
            await send(held[0])
            await until(lambda: not b.session.runtime.introduction_pending)
            status = await c.tick()
            assert not status["owner_control_enabled"] and not status["cloud_connected"]
            assert c.native.introduced_revision != g.controls._revision
            assert b.device.effective_limit() == 0 and not b.rig.bench.device_calls[mark:]

            assert (await b.rig.bench.call(charger, "restored-boot", "BootNotification", BOOT))[0] == 3
            status = await healthy(c)
            assert status["owner_control_enabled"] and status["station_ceiling_a"] == c.current.selected() == 6
            assert b.device.effective_limit() == b.device.current == 6
            assert c.native.introduced_epoch == epoch and c.native.introduced_revision == g.controls._revision
            assert c.requests.receipt(request) == receipt and c.requests.intent() == intent
            assert j.active() == local and j.vendor_id(local) == vendor and not starts(b.rig) and not b.stops()


# Intent: a cloud Start waits until the already applied current has been independently verified.
# Why: the charger ceiling acknowledgement alone does not settle the current command.
async def test_cloud_start_cannot_overtake_current_verification(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        payload = {"connectorId": 1, "idTag": "CLOUD_OWNER"}
        async with interrupted_increase(b, True) as (request, _):
            before = list(b.rig.bench.device_calls)
            reply = await b.rig.bench.cloud_call("start-during-current", "RemoteStartTransaction", payload)
            assert reply[0] == 4 and b.rig.bench.device_calls == before
            assert b.c.requests.receipt(request)["state"] == "accepted"
        assert b.c.requests.receipt(request)["state"] == "completed"
        reply = await b.rig.bench.cloud_call("start-after-current", "RemoteStartTransaction", payload)
        assert reply[0] == 3 and reply[2] == {"status": "Accepted"}
        assert len(starts(b.rig)) == 1 and b.device.effective_limit() == 32


# Intent: neither a fresh Start nor an already validated positive profile can win after shutdown.
# Why: the live process has already retired positive permission while its charger link is closing.
async def test_fresh_starts_wait_during_shutdown_storage_refusal(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        j, g = b.session.journal, b.session.gateway
        native_start = START | {"idTag": "NATIVE_TIMER"}
        tag = {"idTag": native_start["idTag"]}
        before_shutdown = await b.rig.bench.call(b.sock, "authorize-before-shutdown", "Authorize", tag)
        assert before_shutdown[0] == 3 and before_shutdown[2]["idTagInfo"]["status"] == "Accepted"
        validate = g.charger.validate_send
        validated, finish = asyncio.Event(), asyncio.Event()

        # Let the real positive profile pass native validation before requesting retirement.
        async def delay_dispatch(action, payload):
            result = await validate(action, payload)
            if action == "SetChargingProfile" and not validated.is_set():
                assert callable(result)
                validated.set()
                await finish.wait()
            return result

        monkeypatch.setattr(g.charger, "validate_send", delay_dispatch)
        g.controls.invalidate()
        waiting = asyncio.create_task(b.rig.bench.call(b.sock, "authorize-already-waiting", "Authorize", tag))
        try:
            await asyncio.wait_for(validated.wait(), 3)
            before = list(b.rig.bench.device_calls)
            j.db.execute(
                "CREATE TEMP TRIGGER refuse_hold BEFORE INSERT ON meta WHEN NEW.key='control' "
                "BEGIN SELECT RAISE(ABORT,'shutdown hold storage temporarily unavailable'); END"
            )
            try:
                with pytest.raises(sqlite3.Error):
                    b.c.request_stop()
            finally:
                j.db.execute("DROP TRIGGER refuse_hold")
        finally:
            finish.set()
            earlier = await waiting
        assert earlier[0] == 3 and earlier[2]["idTagInfo"]["status"] == "Invalid"
        reply = await b.rig.bench.cloud_call(
            "start-during-shutdown", "RemoteStartTransaction", {"connectorId": 1, "idTag": "CLOUD_OWNER"}
        )
        assert reply[0] == 4
        authorized = await b.rig.bench.call(b.sock, "authorize-during-shutdown", "Authorize", tag)
        assert authorized[0] == 3 and authorized[2]["idTagInfo"]["status"] == "Invalid"
        reported = await b.rig.bench.call(b.sock, "native-start-during-shutdown", "StartTransaction", native_start)
        assert reported[0] == 4 and j.active() is None and b.rig.bench.device_calls == before


# Intent: native-first original activity remains at zero until its genuine OCPP Start and positive plan identification.
# Why: native activity alone is neither a local transaction nor permission to Stop or restore a positive ceiling.
@pytest.mark.parametrize("applied", [False, True])
@pytest.mark.parametrize("demand", [False, True])
@pytest.mark.parametrize("restart", [False, True])
async def test_native_first_awaits_real_daily_report(
    tmp_path, tls, unused_tcp_port, monkeypatch, applied, demand, restart
):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        async with interrupted_increase(b, applied) as (request, release):
            provisional = b.session.journal.get("next_transaction") + 1
            b.device.active = provisional
            b.rig.peer.plan_session = (provisional, 9)
            b.device.fire_plan(9)
            b.rig.peer.paused = False
            b.rig.peer.permission_enabled = demand
            b.rig.bench.cp, b.rig.bench.connection = ("C", "Charging") if demand else ("B", "Plug")
            if not demand:
                b.device.requested_current = 0
            await b.c.native.read()
            release.set()
        assert b.c.requests.receipt(request)["state"] == "failed"
        assert b.c.current.selected() == 6 and b.device.effective_limit() == 0
        if restart:
            await crash(b.session)
            b.session = managed_session(b.rig)
            await b.session.start()
            b.c = ManagedController(b.session)
        async with b.rig.charger(b.session) if restart else nullcontext(b.sock) as b.sock:
            if restart:
                await introduced(b.rig, b.session, b.sock, "current-native-first-restart")
            for _ in range(4):
                await b.c.tick()
                assert b.device.current == b.device.effective_limit() == 0 and not b.stops()
                assert b.session.journal.active() is None and b.c.requests.intent().mode == "app"
            reply = await b.rig.bench.call(
                b.sock,
                "genuine-daily-report",
                "StartTransaction",
                START | {"idTag": original["idTag"], "timestamp": datetime.fromtimestamp(b.clock.now, UTC).isoformat()},
            )
            assert reply[0] == 3 and reply[2]["idTagInfo"]["status"] == "Accepted"
            local = reply[2]["transactionId"]
            b.rig.peer.plan_session = (local, 9)
            await assert_daily_recovery(b, local, original, demand)


# Intent: current recovery allocates a genuine daily report before the charger knows its OCPP number.
# Why: current recovery must keep its zero hold until the independent native source has the allocated number.
@pytest.mark.parametrize("restart", [False, True])
async def test_unnumbered_daily_interrupts_current_selection(tmp_path, tls, unused_tcp_port, restart):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        async with interrupted_increase(b, False) as (request, release):
            midnight = int(datetime(2026, 11, 12, tzinfo=ZONE).timestamp())
            body, attempt = unnumbered(b, midnight, "current-recovery-unnumbered.json")
            b.device.requested_current = 0
            await b.c.native.read()
            if restart:
                b.c.current.worker.cancel()
                await asyncio.gather(b.c.current.worker, return_exceptions=True)
            release.set()
        if restart:
            await crash(b.session)
            b.session = managed_session(b.rig)
            await b.session.start()
            b.c = ManagedController(b.session)

        async with b.rig.charger(b.session) if restart else nullcontext(b.sock) as b.sock:
            if restart:
                await introduced(b.rig, b.session, b.sock, "current-unnumbered-after-replacement")
            await b.c.tick()
            j = b.session.journal
            assert j.current_change.read().recovering and b.c.requests.intent().mode == "app"
            assert j.active() is None and b.device.effective_limit() == 0

            for rejected in (body | {"meterStart": body["meterStart"] + 1}, body | {"idTag": "CLOUD_OWNER"}):
                reply = await b.rig.bench.call(b.sock, uuid.uuid4().hex, "StartTransaction", rejected)
                assert reply[0] == 4 and j.active() is None and b.device.effective_limit() == 0
            b.rig.bench.history.append(attempt | {"filename": "another-attempt.json", "startMs": 175})
            ambiguous = await b.rig.bench.call(b.sock, uuid.uuid4().hex, "StartTransaction", body)
            assert ambiguous[0] == 4 and j.active() is None
            b.rig.bench.history.pop()

            reply = await b.rig.bench.call(b.sock, uuid.uuid4().hex, "StartTransaction", body)
            assert reply[0] == 3 and reply[2]["idTagInfo"]["status"] == "Accepted"
            local = reply[2]["transactionId"]
            assert j.active() == local and j.current_change.read().value["reported_local"] == local
            await b.c.tick()
            assert b.device.effective_limit() == 0 and not b.stops() and not starts(b.rig)

            b.device.active = local
            b.rig.peer.plan_session = (local, 987655)
            await b.c.tick()
            assert b.device.effective_limit() == 0 and not b.stops() and not starts(b.rig)
            b.rig.peer.plan_session = (local, 9)
            await assert_daily_recovery(b, local, original, demand=False)
            assert b.c.requests.receipt(request)["state"] == "failed"


# Intent: renew expired daily approval through the replacement charger's own cloud registration.
# Why: a retiring vendor connection can collect old replies while it no longer grants new authority.
async def test_current_recovery_waits_for_current_cloud_authorization(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        g, j, runtime = b.session.gateway, b.session.journal, b.session.runtime
        cloud_epoch = g._vendor_epoch
        async with interrupted_increase(b, False) as (_, release):
            midnight = int(datetime(2026, 11, 12, tzinfo=ZONE).timestamp())
            body, _ = unnumbered(b, midnight, "current-recovery-unnumbered.json")
            b.device.requested_current = 0
            await b.c.native.read()
            release.set()
        assert j.current_change.read().recovering and b.device.effective_limit() == 0

        draining, retire = asyncio.Event(), asyncio.Event()
        finish = g.finish_sent_start

        # Keep the old vendor connection open while the replacement charger completes Boot.
        async def drain():
            draining.set()
            await retire.wait()
            await finish()

        monkeypatch.setattr(g, "finish_sent_start", drain)
        async with b.rig.charger(b.session) as charger:
            try:
                assert (await b.rig.bench.call(charger, "replacement-boot", "BootNotification", BOOT))[0] == 3
                await asyncio.wait_for(draining.wait(), 3)
                await until(lambda: g.controls.ready and not runtime.introduction_pending)
                assert g._vendor_epoch == cloud_epoch and not runtime.vendor_registered
                g.auth_info.put(body["idTag"], {"status": "Expired"})
                mark = len(b.rig.bench.calls)
                refused = await b.rig.bench.call(charger, "expired-daily-while-cloud-retires", "StartTransaction", body)
                assert refused[:3] == [4, "expired-daily-while-cloud-retires", "InternalError"]
                assert j.active() is None and g.auth_info.stored(body["idTag"]) == {"status": "Expired"}
                assert not any(frame[0] == 2 and frame[2] == "Authorize" for frame in b.rig.bench.calls[mark:])
            finally:
                retire.set()

            await until(lambda: runtime.vendor_registered)
            assert g._vendor_epoch != cloud_epoch
            accepted = await b.rig.bench.call(charger, "daily-after-cloud-registration", "StartTransaction", body)
            assert accepted[0] == 3 and accepted[2]["idTagInfo"]["status"] == "Accepted"
            assert j.active() == j.current_change.read().value["reported_local"] == accepted[2]["transactionId"]
            assert sum(frame[0] == 2 and frame[2] == "Authorize" for frame in b.rig.bench.calls[mark:]) == 1
            assert b.device.effective_limit() == 0 and not b.stops() and not starts(b.rig)


# Intent: process loss before a pending increase completes cannot turn it into Pause or Stop an independent daily.
# Why: both unapplied and physically applied writes must recover the previous verified ceiling from durable state.
@pytest.mark.parametrize("applied", [False, True])
@pytest.mark.parametrize("demand", [False, True])
async def test_restart_during_pending_increase(tmp_path, tls, unused_tcp_port, monkeypatch, applied, demand):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        async with interrupted_increase(b, applied) as (_, release):
            local = await b.start_plan(9, demand=demand)
            await b.c.native.read()
            async with asyncio.timeout(3):
                while b.session.journal.next_delivery() is not None or b.session.gateway.vendor._pending:
                    await asyncio.sleep(0.01)
            b.c.current.worker.cancel()
            await asyncio.gather(b.c.current.worker, return_exceptions=True)
            release.set()
        await crash(b.session)
        b.session = managed_session(b.rig)
        await b.session.start()
        b.c = ManagedController(b.session)
        assert b.c.current.selected() == 6 and b.c.requests.intent().mode == "app"
        async with b.rig.charger(b.session) as b.sock:
            await introduced(b.rig, b.session, b.sock, "pending-current-replacement")
            assert not b.stops() and b.device.effective_limit() == 0
            await assert_daily_recovery(b, local, original, demand)


# Intent: current recovery requires fresh native station inventory before the first or retried settlement.
# Why: a previous composite reply cannot prove that the physical profile is still present.
@pytest.mark.parametrize("lose_on_retry", [False, True], ids=["first-publication", "retry"])
async def test_overlap_recovery_requires_live_station_before_settlement(
    tmp_path, tls, unused_tcp_port, monkeypatch, lose_on_retry
):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        async with interrupted_increase(b, True) as (identifier, release):
            local = await b.start_plan(9, demand=False)
            await b.c.native.read()
            async with asyncio.timeout(3):
                while b.session.journal.next_delivery() is not None or b.session.gateway.vendor._pending:
                    await asyncio.sleep(0.01)
            b.c.current.worker.cancel()
            await asyncio.gather(b.c.current.worker, return_exceptions=True)
            release.set()
        await crash(b.session)
        b.session = managed_session(b.rig)
        await b.session.start()
        b.c = ManagedController(b.session)
        j = b.session.journal
        async with b.rig.charger(b.session) as b.sock:
            await introduced(b.rig, b.session, b.sock, "station-loss-overlap")
            before = b.c.requests.receipt(identifier)
            assert before["state"] == "uncertain"
            removed = []
            if lose_on_retry:
                j.db.execute(
                    "CREATE TEMP TRIGGER refuse_current_result BEFORE UPDATE ON managed_requests "
                    "WHEN NEW.state='failed' "
                    "BEGIN SELECT RAISE(ABORT,'test settlement refusal'); END"
                )
                assert (await b.c.tick())["state"] == "reconciling"
                assert b.c.requests.receipt(identifier) == before
                assert j.current_change.read().recovering and b.device.effective_limit() == 6
                j.db.execute("DROP TRIGGER refuse_current_result")
                removed.append(b.device.profiles.pop(HUB_PROFILE_ID))
            else:
                actual_answer = b.device.answer

                # Let the composite report be correct before the simulated profile disappears.
                def station_vanishes_after_composite(action, payload):
                    result = actual_answer(action, payload)
                    if action == "GetCompositeSchedule" and b.device.effective_limit() == 6 and not removed:
                        removed.append(b.device.profiles.pop(HUB_PROFILE_ID))
                    return result

                monkeypatch.setattr(b.device, "answer", station_vanishes_after_composite)

            await b.c.tick()
            assert removed and j.active() == local
            assert b.c.requests.receipt(identifier) == before
            assert j.current_change.read().recovering and not b.stops() and not starts(b.rig)
            assert b.session.book.station_ceiling_lost()


# Intent: revoke a restored positive offer in the same turn when fresh native evidence disagrees.
# Why: the original session, lifecycle and independently observed current must still support the restored ceiling.
@pytest.mark.parametrize(
    "after_composite",
    (
        "original",
        "source_changed",
        "native_closed",
        "ledger_closed",
        "ledger_closed_before_commit",
        "output_over_previous",
        "draw_over_previous",
        "transport_unavailable",
    ),
)
async def test_first_overlap_settlement_distinguishes_conflict_from_unavailable(
    tmp_path, tls, unused_tcp_port, monkeypatch, after_composite
):
    async with timer_bench(tmp_path, tls, unused_tcp_port, peer_type=OrderedNativePeer) as b:
        async with interrupted_increase(b, True) as (identifier, release):
            local = await b.start_plan(9, demand=True)
            await b.c.native.read()
            async with asyncio.timeout(3):
                while b.session.journal.next_delivery() is not None or b.session.gateway.vendor._pending:
                    await asyncio.sleep(0.01)
            b.c.current.worker.cancel()
            await asyncio.gather(b.c.current.worker, return_exceptions=True)
            release.set()
        await crash(b.session)
        b.session = managed_session(b.rig)
        await b.session.start()
        b.c = ManagedController(b.session)
        j = b.session.journal
        async with b.rig.charger(b.session) as b.sock:
            await introduced(b.rig, b.session, b.sock, "first-settlement-scope")
            assert b.device.effective_limit() == 0
            before = b.c.requests.receipt(identifier)
            assert before["state"] == "uncertain"
            result = b.device.answer
            positive_composites = []
            ledger_closes = after_composite in ("ledger_closed", "ledger_closed_before_commit")
            queued_report = None
            native_value = b.rig.peer.native

            # Leave the charger profile and composite intact while its independent connector or meter disagrees.
            def native_after_positive_composite(key):
                value = native_value(key)
                if positive_composites and b.device.effective_limit() == 6:
                    if after_composite == "output_over_previous" and key == "CONNECTOR":
                        value[0]["outLimit"] = 160
                    elif after_composite == "draw_over_previous" and key == "METER":
                        value[0]["meterData"].update(cur=[160, 0, 0], power=[3840, 0, 0, 3840])
                return value

            # Arrange the independent native change after the simulated charger confirms the previous limit.
            def observe_after_positive_composite(action, payload):
                answer = result(action, payload)
                if action == "GetCompositeSchedule" and b.device.effective_limit() == 6:
                    positive_composites.append(answer)
                    if after_composite == "source_changed":
                        b.rig.peer.plan_session = (local, 98765)
                    elif after_composite == "native_closed":
                        b.device.active = None
                        b.device.requested_current = 0
                        b.rig.peer.permission_enabled = False
                        b.rig.bench.cp, b.rig.bench.connection = "B", "Plug"
                    elif after_composite == "transport_unavailable":
                        b.rig.peer.unavailable = True
                return answer

            monkeypatch.setattr(b.device, "answer", observe_after_positive_composite)
            monkeypatch.setattr(b.rig.peer, "native", native_after_positive_composite)
            if after_composite == "ledger_closed":
                read_result = b.c.native.read_result

                # Deliver the closing report during settlement and let the independent native marker lag behind it.
                async def read_after_closing_report(**kwargs):
                    if b.c.current._settling_overlap is not None and j.active() == local:
                        assert b.device.effective_limit() == 6
                        await b.close_transaction(local)
                        b.device.active = local
                    return await read_result(**kwargs)

                monkeypatch.setattr(b.c.native, "read_result", read_after_closing_report)
            elif after_composite == "ledger_closed_before_commit":
                read_result = b.c.native.read_result

                # Give the already observed Stop the earlier turn while the current receipt still awaits publication.
                def record_closing_report():
                    assert positive_composites and b.device.effective_limit() == 6
                    assert b.c.requests.receipt(identifier) == before and j.active() == local
                    j.stop(
                        uuid.uuid4().hex,
                        {
                            "transactionId": local,
                            "meterStop": START["meterStart"],
                            "timestamp": datetime.fromtimestamp(b.clock.now, UTC).isoformat(),
                        },
                    )

                # Submit the journal update in the normal decision queue after the actual native read completes.
                async def queue_closure_after_read(**kwargs):
                    nonlocal queued_report
                    native = await read_result(**kwargs)
                    if b.c.current._settling_overlap is not None and queued_report is None:
                        assert native.physical.transaction_open and native.physical.native_transaction_id == local
                        queued_report = asyncio.create_task(b.c.commands.run(record_closing_report), eager_start=True)
                    return native

                monkeypatch.setattr(b.c.native, "read_result", queue_closure_after_read)
            try:
                status = await b.c.tick()
                if after_composite == "ledger_closed_before_commit":
                    assert queued_report is not None and j.outcomes.stop_report_closed(local)
                    await queued_report
                receipt = b.c.requests.receipt(identifier)
                change = j.current_change.read().value
                assert positive_composites and not b.stops() and not starts(b.rig)
                assert j.active() == (None if ledger_closes else local)
                if after_composite == "original":
                    assert receipt["state"] == "failed" and b.device.effective_limit() == 6
                else:
                    assert receipt == before and j.current_change.read().recovering
                    if after_composite != "transport_unavailable":
                        assert status["state"] == "reconciling"
                        assert b.device.effective_limit() == 0 and b.device.current == 0
                        assert b.session.gateway.controls.desired() == 0
                        if after_composite in ("source_changed", "native_closed"):
                            assert change["continuing_local"] is None
                    else:
                        assert b.rig.peer.unavailable_requests and b.c.native.last_verified_at == 0
                        assert b.device.effective_limit() == 6
                if after_composite == "native_closed":
                    assert change["native_open"] is False
                    await b.close_transaction(local)
                elif ledger_closes:
                    b.device.active = None
                    b.device.requested_current = 0
                    b.rig.peer.permission_enabled = False
                    b.rig.bench.cp, b.rig.bench.connection = "B", "Plug"
                if after_composite == "native_closed" or ledger_closes:
                    assert (await healthy(b.c))["station_ceiling_a"] == 6
                    assert b.c.requests.receipt(identifier)["state"] == "failed" and not b.stops() and not starts(b.rig)
            finally:
                b.rig.peer.unavailable = False
                b.rig.peer.plan_session = (local, 9)


# Intent: actual automatic recovery owns the transaction that settles metadata and its process-replaced receipt.
# Why: a helper-only transaction test would miss removal of the production caller's atomic boundary.
@pytest.mark.parametrize("failure", ["metadata", "receipt", "commit", "unknown-source", "new-pause"])
async def test_automatic_overlap_caller_atomic_rollback(tmp_path, tls, unused_tcp_port, monkeypatch, failure):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        async with interrupted_increase(b, True) as (identifier, release):
            local = await b.start_plan(9)
            await b.c.native.read()
            async with asyncio.timeout(3):
                while b.session.journal.next_delivery() is not None or b.session.gateway.vendor._pending:
                    await asyncio.sleep(0.01)
            b.c.current.worker.cancel()
            await asyncio.gather(b.c.current.worker, return_exceptions=True)
            release.set()
        await crash(b.session)
        b.session = managed_session(b.rig)
        await b.session.start()
        b.c = ManagedController(b.session)
        j = b.session.journal
        async with b.rig.charger(b.session) as b.sock:
            await introduced(b.rig, b.session, b.sock, "atomic-overlap-replacement")
            before = b.c.requests.receipt(identifier)
            assert before["state"] == "uncertain"
            if failure == "commit":
                j.db.execute("CREATE TABLE overlap_parent(id INTEGER PRIMARY KEY)")
                j.db.execute(
                    "CREATE TABLE overlap_child(id REFERENCES overlap_parent(id) DEFERRABLE INITIALLY DEFERRED)"
                )
                trigger = "AFTER UPDATE ON managed_requests WHEN NEW.state='failed'"
                effect = "INSERT INTO overlap_child VALUES(1)"
            else:
                trigger = (
                    "BEFORE INSERT ON meta WHEN NEW.key='managed_current_change' AND "
                    "json_extract(NEW.value,'$.state')='cancelled'"
                    if failure == "metadata"
                    else "BEFORE UPDATE ON managed_requests WHEN NEW.state='failed'"
                )
                effect = "SELECT RAISE(ABORT,'synthetic overlap settlement refusal')"
            j.db.execute(f"CREATE TRIGGER refuse_overlap {trigger} BEGIN {effect}; END")
            assert (await b.c.tick())["state"] == "reconciling"
            assert not j.db.in_transaction
            assert j.get("managed_current_change")["state"] == "recovering"
            assert b.c.requests.receipt(identifier) == before
            assert b.device.effective_limit() == 6 and not b.stops()
            wire = len(b.rig.bench.device_calls)
            assert (await b.c.tick())["state"] == "reconciling"
            assert not any(frame[2] == "SetChargingProfile" for frame in b.rig.bench.device_calls[wire:])
            assert b.c.requests.receipt(identifier) == before and b.device.effective_limit() == 6
            j.db.execute("DROP TRIGGER refuse_overlap")
            if failure == "new-pause":
                b.c.command(uuid.uuid4().hex, "pause", b.c.requests.intent().revision)
                await b.c.pause_task
                pause_control = copy.deepcopy(j.get("control"))
                pause_intent = b.c.requests.intent()
                await b.c.current.recover_overlap()
                assert j.get("control") == pause_control and b.c.requests.intent() == pause_intent
                assert b.c.requests.receipt(identifier) == before and b.device.effective_limit() == 0
                await b.close_transaction(local)
                # The local Stop reply can arrive before cloud delivery settles the lifecycle.
                await until(lambda: j.next_delivery() is None)
                assert (await healthy(b.c))["local_hold_verified"]
                settled = {**before, "state": "failed"}
                assert b.c.requests.receipt(identifier) == settled
                b.c.command(uuid.uuid4().hex, "app_control", b.c.requests.intent().revision)
                assert (await healthy(b.c))["owner_control_enabled"]
                assert b.c.requests.receipt(identifier) == settled
                return
            if failure == "unknown-source":
                intent, wire = b.c.requests.intent(), len(b.rig.bench.device_calls)
                b.rig.peer.plan_session = (local, 987654)
                pending = await b.c.current.recover_overlap()
                assert isinstance(pending, Pending) and pending.reason is Prerequisite.SOURCE
                assert b.device.effective_limit() == 0 and not b.stops()
                assert b.c.requests.intent() == intent and j.active() == local
                assert b.session.gateway.controls.ready and b.session.gateway.controls.desired() == 0
                assert not j.get("managed_control_fault") and not starts(b.rig)
                limits = [
                    period["limit"]
                    for frame in b.rig.bench.device_calls[wire:]
                    if frame[2] == "SetChargingProfile"
                    for period in frame[3]["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"]
                ]
                assert limits and set(limits) == {0}
                assert j.get("managed_current_change")["state"] == "recovering"
                assert j.get("managed_current_change")["continuing_local"] is None
                assert j.get("managed_current_change")["source_boot"] == b.session.gateway.boot_observation
                assert b.c.requests.receipt(identifier) == before
                b.rig.peer.plan_session = (local, 9)
            trace = len(b.rig.bench.device_calls)
            await b.c.current.recover_overlap()
            limits = [
                frame[3]["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"]
                for frame in b.rig.bench.device_calls[trace:]
                if frame[2] == "SetChargingProfile"
            ]
            if failure == "unknown-source":
                assert limits and limits[-1] == 6
            else:
                assert not limits
            assert j.get("managed_current_change")["state"] == "cancelled"
            assert b.c.requests.receipt(identifier)["state"] == "failed"
            assert j.active() == local and b.device.effective_limit() == 6 and not b.stops()


# Intent: an accepted daily lifecycle with missing or conflicting native plan evidence stays at zero until identified.
# Why: an open zero-draw session and a daily tag alone cannot establish which operation owns the physical activity.
@pytest.mark.parametrize("plan", [None, 987654])
@pytest.mark.parametrize("demand", [False, True])
async def test_unknown_source_holds_zero(tmp_path, tls, unused_tcp_port, monkeypatch, plan, demand):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        async with interrupted_increase(b, True) as (_, release):
            local = await b.start_plan(9, demand=demand)
            b.rig.peer.plan_session = (local, plan)
            await b.c.native.read()
            release.set()
        for _ in range(4):
            await b.c.tick()
            assert b.device.effective_limit() == b.device.current == 0
            assert b.c.current.selected() == 6 and b.c.requests.intent().mode == "app" and not b.stops()
        b.rig.peer.plan_session = (local, 9)
        await assert_daily_recovery(b, local, original, demand)


# Intent: owner Pause retains unrestricted Stop authority during an overlapping selection and its zero recovery.
# Why: automatic cancellation must preserve the daily, but an explicit owner Pause must still stop and hold it.
@pytest.mark.parametrize("applied", [False, True])
@pytest.mark.parametrize("during_worker", [False, True])
async def test_explicit_pause_preempts_current_recovery(
    tmp_path, tls, unused_tcp_port, monkeypatch, applied, during_worker
):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        pause = uuid.uuid4().hex
        async with interrupted_increase(b, applied) as (_, release):
            local = await b.start_plan(9)
            await b.c.native.read()
            if during_worker:
                b.c.command(pause, "pause", b.c.requests.intent().revision)
                await b.c.pause_task
            release.set()
        if not during_worker:
            b.c.command(pause, "pause", b.c.requests.intent().revision)
            await b.c.pause_task
        assert set(b.stops()) == {local} and b.device.effective_limit() == 0
        assert b.c.requests.intent().mode == "paused" and b.c.current.selected() == 6
        await b.close_transaction(local)
        assert (await healthy(b.c))["local_hold_verified"]
        assert b.c.requests.receipt(pause)["state"] == "completed"
        returning = uuid.uuid4().hex
        b.c.command(returning, "app_control", b.c.requests.intent().revision)
        assert (await healthy(b.c))["station_ceiling_a"] == 6
        assert b.c.requests.receipt(returning)["state"] == "completed"
        following = await b.advance_idle_to(int(datetime(2026, 11, 12, tzinfo=ZONE).timestamp()))
        assert following not in (None, local) and (await healthy(b.c))["current_a"] == 6
        assert set(b.stops()) == {local} and b.device.plans == {9: original} and not starts(b.rig)


# Intent: source changes during final send validation revoke positive recovery and retain zero until reidentified.
# Why: an earlier matching native plan cannot authorize a release after fresher evidence contradicts its source.
@pytest.mark.parametrize("reject_rollback", [False, True])
async def test_source_changes_before_positive_send(tmp_path, tls, unused_tcp_port, monkeypatch, reject_rollback):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        async with interrupted_increase(b, True) as (_, release):
            local = await b.start_plan(9)
            await b.c.native.read()
            release.set()
        native_send = b.c.native.validate_send
        changed = False
        attempts = []
        wire = len(b.rig.bench.device_calls)
        change_id = b.session.journal.get("managed_current_change")["id"]
        answer, refusals = b.device.answer, []

        # Refuse rollback only after the genuine positive validator has observed the changed source.
        def reject_actual_rollback(action, payload):
            if reject_rollback and attempts and action == "SetChargingProfile":
                limit = payload["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"]
                if limit == 0:
                    refusals.append(copy.deepcopy(payload))
                    return {"status": "Rejected"}
            return answer(action, payload)

        monkeypatch.setattr(b.device, "answer", reject_actual_rollback)

        # Change only independent peer evidence immediately before the actual outgoing positive-profile gate.
        async def changed_source(action, payload) -> GateDecision | None:
            nonlocal changed
            if action == "SetChargingProfile":
                limit = payload["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"]
                if limit == 6 and not changed:
                    attempt = b.session.gateway.controls.release_attempt
                    assert attempt is not None and attempt.purpose == "automatic"
                    assert not attempt.finished and not attempt.positive_may_have_dispatched
                    assert attempt.ticket == b.session.journal.get("control")["ticket"]
                    assert b.session.journal.get("managed_current_change")["continuing_local"] == local
                    attempts.append(attempt)
                    b.rig.peer.plan_session = (local, 987654)
                    changed = True
            return await native_send(action, payload)

        b.session.gateway.charger.validate_send = changed_source
        await b.c.tick()
        assert changed and b.device.effective_limit() == b.device.current == 0 and not b.stops()
        assert len(attempts) == 1
        attempt = attempts[0]
        assert attempt.known_unsent() and attempt.zero_may_have_dispatched
        result = attempt.result()
        assert result.claimed and result.pending is not None and result.pending.reason is Prerequisite.SOURCE
        assert result.initial_failure_kind is None and not result.published
        assert not result.effects.positive_dispatched and not result.effects.positive_verified
        assert b.session.gateway.controls.release_attempt is None
        profiles = [item for item in b.rig.bench.device_calls[wire:] if item[2] == "SetChargingProfile"]
        assert len(profiles) == 1
        assert profiles[0][3]["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"] == 0
        recovery = b.session.journal.get("managed_current_change")
        assert recovery["id"] == change_id and recovery["state"] == "recovering"
        assert recovery["source_boot"] == attempt.scope.boot and recovery["continuing_local"] is None
        if reject_rollback:
            assert len(refusals) == 1 and not attempt.zero_confirmed
            assert type(result.failure) is UnavailableError and result.failure_kind is FailureKind.TRANSPORT
            assert result.cleanup_failed and not result.effects.zero_verified
            fault = copy.deepcopy(b.session.journal.get("managed_control_fault"))
            assert fault["classification"] == "owner_release_unconfirmed"
            assert b.session.journal.get("control")["uncertain"] is True
            assert not b.session.gateway.controls.ready
            monkeypatch.setattr(b.device, "answer", answer)
            b.rig.peer.plan_session = (local, 9)
            status = await b.c.tick()
            assert b.session.journal.get("managed_control_fault") == fault and status["state"] == "attention"
            assert b.c.requests.intent().mode == "app" and b.c.current.selected() == 6
            assert b.device.effective_limit() == b.device.current == 0 and b.device.plans == {9: original}
            assert not b.stops() and not starts(b.rig)
            return
        assert result.effects.zero_verified and result.failure is None and not result.cleanup_failed and not refusals
        assert not b.session.journal.get("managed_control_fault")
        assert b.session.journal.get("control")["uncertain"] is False
        for _ in range(4):
            await b.c.tick()
            assert b.device.effective_limit() == 0 and b.c.requests.intent().mode == "app"
        b.rig.peer.plan_session = (local, 9)
        await assert_daily_recovery(b, local, original, True)


# Intent: continuing an independent daily session also requires a fresh zero immediately before positive dispatch.
# Why: the current overlap's prior zero sample cannot authorize a release after the reported output changes.
async def test_current_overlap_checks_fresh_zero_at_send(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        async with interrupted_increase(b, True) as (_, release):
            local = await b.start_plan(9)
            await b.c.native.read()
            release.set()
        peer = b.session.gateway.charger
        validate, native = peer.validate_send, b.rig.peer.native
        attempts = []

        # Report an unsupported release condition only in the newer read, without replacing proxy validation.
        def positive_output(key):
            value = native(key)
            if key == "CONNECTOR":
                value[0]["outLimit"] = 10
            return value

        # Change only the independent connector reading for the actual positive station command.
        async def changed_at_send(action, payload):
            if (
                action != "SetChargingProfile"
                or payload["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"] == 0
            ):
                return await validate(action, payload)
            attempts.append(action)
            with monkeypatch.context() as patch:
                patch.setattr(b.rig.peer, "native", positive_output)
                return await validate(action, payload)

        mark = len(b.rig.bench.received_limits)
        with monkeypatch.context() as patch:
            patch.setattr(peer, "validate_send", changed_at_send)
            await b.c.tick()
        assert attempts == ["SetChargingProfile"] and b.device.effective_limit() == 0
        assert all(limit == 0 for limit in b.rig.bench.received_limits[mark:])
        assert b.session.journal.active() == local and not b.stops()
        await assert_daily_recovery(b, local, original, True)


# Intent: repeated unavailable native reads retain zero recovery instead of consuming permission or inventing Pause.
# Why: loss of source evidence must remain recoverable once the same daily transaction is positively identified.
async def test_native_outage_during_recovery(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        async with interrupted_increase(b, True) as (_, release):
            local = await b.start_plan(9)
            await b.c.native.read()
            release.set()
        observer = b.session.prepared.observer
        original_port = observer.port

        # Drop only the independent local HTTP read; the engine and OCPP station-zero receipt stay real.
        async def unavailable(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.close()
            await writer.wait_closed()

        async with await asyncio.start_server(unavailable, "127.0.0.1", 0) as server:
            observer.port = server.sockets[0].getsockname()[1]
            try:
                for _ in range(5):
                    await b.c.tick()
                    assert b.device.effective_limit() == 0 and not b.stops() and b.c.requests.intent().mode == "app"
                    assert not b.session.journal.get("managed_control_fault")
            finally:
                observer.port = original_port
        await assert_daily_recovery(b, local, original, True)


# Intent: an explicit Pause accepted before process loss retains its own authority and the prior selected six amperes.
# Why: recovery of the older pending increase must neither replace the Pause ticket nor promote its unverified target.
@pytest.mark.parametrize("applied", [False, True])
async def test_restart_after_explicit_pause_of_pending_increase(tmp_path, tls, unused_tcp_port, monkeypatch, applied):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        async with interrupted_increase(b, applied) as (_, release):
            local = await b.start_plan(9)
            await b.c.native.read()
            pause = uuid.uuid4().hex
            b.c.command(pause, "pause", b.c.requests.intent().revision)
            await b.c.pause_task
            b.c.current.worker.cancel()
            await asyncio.gather(b.c.current.worker, return_exceptions=True)
            release.set()
        await crash(b.session)
        b.session = managed_session(b.rig)
        await b.session.start()
        b.c = ManagedController(b.session)
        assert b.c.current.selected() == 6 and b.c.requests.intent().mode == "paused"
        async with b.rig.charger(b.session) as b.sock:
            await introduced(b.rig, b.session, b.sock, "paused-pending-selection")
            assert set(b.stops()) == {local} and b.device.effective_limit() == 0
            await b.close_transaction(local)
            assert (await healthy(b.c))["local_hold_verified"] and b.c.current.selected() == 6


# Intent: idle replacement retains Pause and the previous verified current after an interrupted increase.
# Why: process loss cannot promote an unverified target or implicitly return control to the app.
async def test_idle_restart_keeps_existing_fail_closed_policy(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        async with interrupted_increase(b, True) as (_, release):
            b.c.current.worker.cancel()
            await asyncio.gather(b.c.current.worker, return_exceptions=True)
            release.set()
        await crash(b.session)
        b.session = managed_session(b.rig)
        await b.session.start()
        b.c = ManagedController(b.session)
        async with b.rig.charger(b.session) as b.sock:
            await introduced(b.rig, b.session, b.sock, "idle-pending-selection")
            assert (await healthy(b.c))["local_hold_verified"]
            assert b.c.requests.intent().mode == "paused" and b.c.current.selected() == 6
            assert b.device.effective_limit() == 0 and not b.stops() and not starts(b.rig)


# Intent: either order of genuine daily closure remains at zero until both native and OCPP confirm closure.
# Why: a StopTransaction alone or an idle native observation cannot release an unresolved operation hold.
@pytest.mark.parametrize("first", ["native", "ocpp", "ocpp-unplugged"])
async def test_closure_disagreement_stays_zero(tmp_path, tls, unused_tcp_port, monkeypatch, first):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        async with interrupted_increase(b, True) as (_, release):
            local = await b.start_plan(9)
            b.rig.peer.plan_session = (local, 987654)
            await b.c.native.read()
            release.set()
        if first == "native":
            b.device.active = None
            b.device.requested_current = 0
            b.rig.peer.permission_enabled = False
            b.rig.bench.cp, b.rig.bench.connection = "B", "Plug"
        else:
            await b.close_transaction(local)
            b.device.active = local
            if first == "ocpp-unplugged":
                b.rig.bench.cp, b.rig.bench.connection = "A", "Unplug"
        for _ in range(4):
            await b.c.tick()
            assert b.device.effective_limit() == 0 and not b.stops() and b.c.requests.intent().mode == "app"
        if first == "native":
            await b.close_transaction(local)
        else:
            b.device.active = None
            b.rig.bench.cp, b.rig.bench.connection = "B", "Plug"
        assert (await healthy(b.c))["station_ceiling_a"] == 6 and b.c.current.selected() == 6
        following = await b.advance_idle_to(int(datetime(2026, 11, 12, tzinfo=ZONE).timestamp()))
        assert following not in (None, local) and (await healthy(b.c))["current_a"] == 6
        assert not b.stops() and b.device.plans == {9: original} and not starts(b.rig)


# Intent: a lost zero acknowledgement leaves retryable operation recovery without Stop or a positive restoration.
# Why: accepting the target earlier must not turn failed restriction into Pause authority over the independent daily.
async def test_zero_rejection_retries_without_stop(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        original = copy.deepcopy(b.device.plans[9])
        answer = b.device.answer

        # Refuse only the restrictive station-profile write at the independent firmware endpoint.
        def reject_zero(action, payload):
            if action == "SetChargingProfile":
                limit = payload["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"]
                if limit == 0:
                    return {"status": "Rejected"}
            return answer(action, payload)

        async with interrupted_increase(b, True) as (_, release):
            local = await b.start_plan(9)
            await b.c.native.read()
            monkeypatch.setattr(b.device, "answer", reject_zero)
            release.set()
        for _ in range(3):
            status = await b.c.tick()
            assert not status["owner_control_enabled"] and not status["local_hold_verified"]
            assert b.session.gateway.controls.desired() == 0
            assert b.c.current.selected() == 6 and b.c.requests.intent().mode == "app" and not b.stops()
        monkeypatch.setattr(b.device, "answer", answer)
        await assert_daily_recovery(b, local, original, True)


# Intent: a new owner Pause at the actual positive send gate revokes recovery and still stops the genuine daily.
# Why: successful earlier source checks cannot let an old operation bypass newer owner intent.
async def test_pause_at_positive_send_gate(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        async with interrupted_increase(b, True) as (_, release):
            local = await b.start_plan(9)
            await b.c.native.read()
            release.set()
        native_send = b.c.native.validate_send
        pause = uuid.uuid4().hex
        requested = False

        # Submit the real command while source validation awaits the physical positive-profile send gate.
        async def pause_before_send(action, payload) -> GateDecision | None:
            nonlocal requested
            if action == "SetChargingProfile":
                limit = payload["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"]
                if limit == 6 and not requested:
                    requested = True
                    b.c.command(pause, "pause", b.c.requests.intent().revision)
            return await native_send(action, payload)

        b.session.gateway.charger.validate_send = pause_before_send
        await b.c.tick()
        await b.c.pause_task
        assert requested and b.device.effective_limit() == 0 and b.c.requests.intent().mode == "paused"
        assert b.c.current.selected() == 6 and set(b.stops()) == {local}
        await b.close_transaction(local)
        assert (await healthy(b.c))["local_hold_verified"]
        assert b.c.requests.receipt(pause)["state"] == "completed" and not starts(b.rig)


# Intent: exercise a native refusal during the worker's protective hold for an independent session.
# Why: the exact previous selection and outstanding recovery must survive until the owner can verify zero.
async def test_overlap_protective_refusal_keeps_recovery_owned(tmp_path, tls, unused_tcp_port, monkeypatch):
    from ics_proxy_core.engine.security import SecurityError

    async with timer_bench(tmp_path, tls, unused_tcp_port) as b:
        denied = False

        # Interrupt only the immediate protection attempt, leaving ordinary native rechecks in charge.
        async def unavailable():
            nonlocal denied
            denied = True
            raise SecurityError("protective verification refused")

        with monkeypatch.context() as patch:
            patch.setattr(b.c.current, "protect_overlap", unavailable)
            async with interrupted_increase(b, True) as (request, release):
                local = await b.start_plan(9, demand=False)
                await b.c.native.read()
                release.set()
        assert denied and b.c.current.selected() == 6
        assert b.c.requests.receipt(request)["state"] == "failed"
        assert b.session.journal.current_change.read().recovering and not b.stops()
        await b.c.current.protect_overlap()
        assert b.device.effective_limit() == 0 and b.session.journal.active() == local
