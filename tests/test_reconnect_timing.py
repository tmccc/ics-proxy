"""Real idle reconnects against an independent device clock and the shared control owner."""

import asyncio
import copy
import uuid
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from ics_proxy_core.engine import recovery_coordinator
from ics_proxy_core.engine.managed import ManagedController
from tests.current_rig import select
from tests.handover_helpers import crash
from tests.managed_rig import healthy, introduced, managed_session, starts
from tests.native_schedule_support import timer_bench
from tests.tls_support import tls as tls


# Establish the same ordinary idle reintroduction as a replaced managed service with a selected ceiling.
@asynccontextmanager
async def reconnect(tmp_path, tls, port):
    async with timer_bench(tmp_path, tls, port) as b, AsyncExitStack() as peers:
        await select(b, 32)
        await healthy(b.c)
        assert b.c.current.selected() == 32
        # Reintroduce the idle managed station under a fresh authenticated connection.
        await b.c.charging.close()
        await crash(b.session)
        b.session = managed_session(b.rig)
        await b.session.start()
        b.c = ManagedController(b.session)
        b.session.gateway.policy = replace(b.session.gateway.policy, max_current_a=32)
        b.session.gateway.controls.policy = b.session.gateway.policy
        b.sock = await peers.enter_async_context(b.rig.charger(b.session))
        await introduced(b.rig, b.session, b.sock, "simulated-reconnect")
        c, g = b.c, b.session.gateway
        assert g.controls.ready and g.controls.desired() == b.device.effective_limit() == 0
        assert c.current.selected() == 32
        yield b


# Intent: exercise the real positive profile and rollback under future, invalid and expired replies.
# Why: only a fresh present response can complete the handover, including after the final timed read.
@pytest.mark.parametrize(
    "scenario",
    [
        "nominal",
        "transient",
        "fixed_670ms",
        "fixed_1300ms",
        "moving_150ms",
        "both_future",
        "rollback_future",
        "expired",
        "above_limit",
    ],
)
async def test_idle_reconnect_confirmation(tmp_path, tls, unused_tcp_port, monkeypatch, scenario):
    async with reconnect(tmp_path, tls, unused_tcp_port) as b:
        plan = copy.deepcopy(b.device.plans)
        c, g, j = b.c, b.session.gateway, b.session.journal
        initial = c.requests.intent()
        real = b.device.answer
        observations = []
        releases = []
        reads = []
        changes = []

        # Return new, correlated replies with either a fixed start or a moving lead.
        def reply(action, payload):
            ans = real(action, payload)
            limit = b.device.effective_limit()
            if action == "SetChargingProfile":
                changes.append(limit)
                if limit > 0:
                    releases.append(g.controls.release_attempt)
            if action != "GetCompositeSchedule":
                return ans
            now = datetime.now(UTC)
            if limit > 0:
                observations.append(now)
                if scenario == "fixed_670ms":
                    ans["scheduleStart"] = (observations[0] + timedelta(seconds=0.670)).isoformat()
                if scenario == "fixed_1300ms":
                    ans["scheduleStart"] = (observations[0] + timedelta(seconds=1.30)).isoformat()
                if scenario in ("moving_150ms", "both_future") or (scenario == "transient" and len(observations) == 1):
                    ans["scheduleStart"] = (now + timedelta(seconds=0.150)).isoformat()
                if scenario in ("expired", "rollback_future"):
                    ans["scheduleStart"] = (now - timedelta(seconds=61)).isoformat()
                if scenario == "above_limit":
                    ans["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"] = 42
            elif scenario in ("both_future", "rollback_future") and releases:
                ans["scheduleStart"] = (now + timedelta(seconds=0.15)).isoformat()
            reads.append(limit)
            return ans

        monkeypatch.setattr(b.device, "answer", reply)
        await asyncio.wait_for(c.tick(), timeout=8)
        assert len(releases) == 1 and releases[0].purpose == "automatic"
        op = releases[0].result()
        fault = j.get("managed_control_fault") or {}
        failure = j.get("managed_release_failure") or {}
        assert reads[:2] == [0, 32]
        assert releases[0].preflight_timing_checked
        success = scenario in ("nominal", "transient", "fixed_670ms")
        if success:
            assert (
                not fault
                and op.published
                and op.effects.positive_verified
                and b.device.effective_limit() == c.current.selected()
            )
            assert changes == [c.current.selected()]
        else:
            assert fault.get("classification") == "owner_release_unconfirmed"
            assert changes == [c.current.selected(), 0] and b.device.effective_limit() == 0
            assert op.effects.zero_verified == (scenario not in ("both_future", "rollback_future"))
            assert not op.published and j.get("control")["inhibit"]
            if scenario not in ("expired", "above_limit"):
                assert failure["detail"] == "composite schedule remains outside present coverage"
            monkeypatch.setattr(b.device, "answer", real)
            await c.tick()
            assert j.get("managed_control_fault") == fault and b.device.effective_limit() == 0
        assert c.requests.intent() == initial and b.device.plans == plan
        assert not starts(b.rig) and not b.stops()


# Intent: a fresh read while held can wait across polls without creating a profile ticket.
# Why: repeated future intervals need bounded backoff and independently renewed authority.
@pytest.mark.parametrize("change", ["settle", "pause", "pause_inflight", "excessive", "invalidate"])
async def test_reconnect_at_verified_zero(tmp_path, tls, unused_tcp_port, monkeypatch, change):
    async with reconnect(tmp_path, tls, unused_tcp_port) as b:
        c, j = b.c, b.session.journal
        # Admission confirms the existing zero ticket before invoking the new probe.
        before = j.get("control") | {"uncertain": False}
        now = 0.0
        monkeypatch.setattr(recovery_coordinator, "monotonic", lambda: now)
        calls = b.rig.bench.device_calls
        mark = len(calls)
        observed = asyncio.Event()
        proceed = asyncio.Event()
        real = b.device.answer
        probes = []

        # Simulate two future schedules or an unsafe nonzero limit, then return the real device reply.
        def reply(action, payload):
            value = real(action, payload)
            if action == "GetCompositeSchedule" and len(probes) < 2:
                probes.append(now)
                if change == "excessive":
                    value["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"] = 6
                else:
                    value["scheduleStart"] = (datetime.now(UTC) + timedelta(seconds=10)).isoformat()
            return value

        # Hold the first reply while a Pause or invalidation supersedes the outstanding read.
        async def block(action, payload):
            if action == "GetCompositeSchedule" and not observed.is_set():
                observed.set()
                await asyncio.wait_for(proceed.wait(), timeout=5)

        monkeypatch.setattr(b.device, "answer", reply)
        if change in ("pause_inflight", "invalidate"):
            monkeypatch.setattr(b.rig.bench, "before_reply", block)
            task = asyncio.create_task(c.tick())
            try:
                await asyncio.wait_for(observed.wait(), timeout=5)
                if change == "pause_inflight":
                    c.command(uuid.uuid4().hex, "pause", c.requests.intent().revision)
                else:
                    b.session.gateway.controls.invalidate()
            finally:
                proceed.set()
                await asyncio.wait_for(task, timeout=6)
        else:
            await c.tick()
        assert probes and b.device.effective_limit() == 0
        assert not starts(b.rig) and not b.stops()
        if change == "excessive":
            assert j.get("managed_control_fault")["classification"] == "station_composite_current_exceeded"
        elif change in ("settle", "pause"):
            assert j.get("control") == before and not j.fault.latched()
            await c.tick()
            assert j.get("control") == before
            assert [v[2] for v in calls[mark:] if v[2] in ("GetCompositeSchedule", "SetChargingProfile")] == [
                "GetCompositeSchedule"
            ]
            if change == "pause":
                c.command(uuid.uuid4().hex, "pause", c.requests.intent().revision)
            else:
                now = 1.0
                await c.tick()
                now = 2.99
                await c.tick()
                assert probes == [0, 1] and j.get("control") == before
                assert [v[2] for v in calls[mark:]].count("GetCompositeSchedule") == 2
                now = 3.0
                assert (await healthy(c))["station_ceiling_a"] == 32
                assert sum(v[2] == "SetChargingProfile" for v in calls[mark:]) == 1
        if change.startswith("pause"):
            assert (await healthy(c))["local_hold_verified"]
        if change != "settle":
            assert not any(
                v[2] == "SetChargingProfile"
                and v[3]["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"] > 0
                for v in calls[mark:]
            )
