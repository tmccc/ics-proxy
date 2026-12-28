"""Verify the clock evidence, authority checks and diagnostic boundaries of release reads."""

import asyncio
import json
import uuid
from dataclasses import asdict
from datetime import UTC, datetime, timedelta

import pytest

from ics_proxy_core.engine.composite import ExcessiveCompositeError, FutureScheduleError
from ics_proxy_core.engine.connection_scope import CloudAttemptScope
from ics_proxy_core.engine.managed_diagnostics import protocol_snapshot
from ics_proxy_core.engine.managed_intent import ControlIntent
from ics_proxy_core.engine.recovery_contracts import ALLOW, Pending, Prerequisite, Reply
from ics_proxy_core.engine.release_attempt import ReleaseAttempt
from ics_proxy_core.engine.rpc import UnavailableError
from tests.current_rig import release_bench
from tests.managed_rig import healthy
from tests.prototype_rig import Rig
from tests.tls_support import tls as tls

NOW = datetime(2026, 12, 1, tzinfo=UTC)


# Intent: a zero preflight must yield immediately on future-only evidence without changing the verified hold.
# Why: reading several times in a single wire turn could starve a newer restriction or reuse obsolete proof.
async def test_zero_read_is_single_guarded_and_replaces_old_timing(tmp_path, monkeypatch):
    rig = Rig(tmp_path / "state.db")
    controls = rig.gateway.controls
    try:
        await rig.gateway.stop()
        confirmed = controls._confirmed
        mark = len(rig.charger_frames)
        original = rig.firmware.answer
        offset = 0.154274
        controls.composite_clock = lambda: NOW
        controls.composite_clock_source = lambda: "holdover"

        # Supply a new response on every read and include a field that must never enter diagnostics.
        def answer(action, payload):
            record = original(action, payload)
            record["scheduleStart"] = (NOW + timedelta(seconds=offset)).isoformat()
            record["private"] = "untrusted-marker"
            return record

        monkeypatch.setattr(rig.firmware, "answer", answer)
        with pytest.raises(FutureScheduleError) as caught:
            await controls.verify_reconnect_zero(lambda: ALLOW)
        assert caught.value.ahead_seconds == pytest.approx(offset)
        first = controls.release_timing.preflight
        assert first.attempts == 1 and first.outcome == "future" and first.clock_source == "holdover"
        assert first.offsets_ms == [154.274]
        assert controls._confirmed is confirmed and controls.ready
        assert [frame[2] for frame in rig.charger_frames[mark:]] == ["GetCompositeSchedule"]

        offset = -0.125
        assert await controls.verify_reconnect_zero(lambda: ALLOW) is None
        second = controls.release_timing.preflight
        assert second is not first and second.attempts == 1 and second.outcome == "verified"
        assert second.offsets_ms == [-125] and first.offsets_ms == [154.274]
        assert "untrusted-marker" not in json.dumps(asdict(controls.release_timing))
        assert controls._confirmed is confirmed and controls.ready and controls.desired() == 0
    finally:
        await rig.close()


# Intent: an authority change before dispatch or during a correlated read must prevent a zero proof.
# Why: a now-obsolete effective schedule cannot be reused by the next owner.
@pytest.mark.parametrize("before", [True, False])
async def test_zero_read_revoked_before_or_during_reply(tmp_path, monkeypatch, before):
    rig = Rig(tmp_path / "state.db")
    controls = rig.gateway.controls
    try:
        await rig.gateway.stop()
        mark = len(rig.charger_frames)
        original = rig.firmware.answer
        newer = Pending(Prerequisite.SUPERSEDED, "another owner")
        retired = before

        # The simulated device replies only after a new owner has been observed.
        def answer(action, payload):
            nonlocal retired
            retired = True
            return original(action, payload)

        monkeypatch.setattr(rig.firmware, "answer", answer)
        assert await controls.verify_reconnect_zero(lambda: newer if retired else ALLOW) == newer
        assert controls.release_timing.preflight.outcome == "deferred"
        assert controls.release_timing.preflight.attempts == int(not before)
        assert [frame[2] for frame in rig.charger_frames[mark:]] == ([] if before else ["GetCompositeSchedule"])
        assert controls.desired() == rig.firmware.effective_limit() == 0
    finally:
        await rig.close()


# Intent: excessive present output must surface as the typed station safety violation.
# Why: a changed effective limit is not a transient clock condition and cannot qualify for another read.
async def test_preflight_excessive_limit_rejected_even_with_no_vehicle_current(tmp_path):
    rig = Rig(tmp_path / "state.db")
    try:
        with pytest.raises(ExcessiveCompositeError):
            await rig.gateway.controls.verify_reconnect_zero(lambda: ALLOW)
        assert rig.gateway.controls.release_timing.preflight.outcome == "excessive"
        assert not rig.gateway.controls.ready
        assert [frame[2] for frame in rig.charger_frames] == ["GetCompositeSchedule"]
    finally:
        await rig.close()


# Intent: an adaptive final read still shares the original bounded retry budget, including a stalled RPC.
# Why: releasing a hold cannot strand a positive profile behind an extra full-duration call.
async def test_adaptive_read_uses_one_retry_deadline(tmp_path):
    rig = Rig(tmp_path / "state.db")
    controls = rig.gateway.controls
    controls.composite_clock = lambda: NOW
    release = ReleaseAttempt(
        "automatic",
        ControlIntent("app", 1),
        CloudAttemptScope(1, "boot", 1),
        1,
        lambda: ALLOW,
        preflight_timing_checked=True,
    )
    calls = 0
    try:
        # Return two early clocks, then hold the last correlated read past its deadline.
        async def read(action, payload):
            nonlocal calls
            calls += 1
            if calls == 3:
                await asyncio.Event().wait()
            record = rig.firmware.answer(action, payload)
            record["scheduleStart"] = (NOW + timedelta(milliseconds=400)).isoformat()
            return Reply([3, "synthetic", record])

        with pytest.raises(UnavailableError, match="retry budget expired"):
            async with asyncio.timeout(2):
                await controls._verify_ceiling_result(read, 32, lambda: ALLOW, release=release)
        timing = release.timing.positive
        assert calls == 3 and timing.outcome == "deadline" and timing.attempts == 3
        assert timing.offsets_ms == [400, 400]
        assert timing.elapsed_ms >= 950
    finally:
        await rig.close()


# Intent: store distinct positive and rollback results even when both writes were acknowledged.
# Why: the last composite may conceal an earlier timing failure, or itself fail after a different refusal.
@pytest.mark.parametrize("rollback_future", [False, True])
async def test_release_fault_retains_two_verification_phases(
    tmp_path, tls, unused_tcp_port, monkeypatch, rollback_future
):
    async with release_bench(tmp_path, tls, unused_tcp_port, 32) as b:
        c, device, j = b.c, b.rig.bench.firmware, b.session.journal
        c.command(uuid.uuid4().hex, "pause", c.requests.intent().revision)
        await healthy(c)
        original = device.answer
        controls = b.session.gateway.controls
        controls.composite_clock = lambda: NOW
        controls.composite_clock_source = lambda: "synchronized"

        # Supply identical future offsets to all positive reads, and vary the rollback independently.
        def answer(action, payload):
            result = original(action, payload)
            if action == "GetCompositeSchedule":
                lead = 150 if device.effective_limit() or rollback_future else -50
                result["scheduleStart"] = (NOW + timedelta(milliseconds=lead)).isoformat()
                result["extra"] = "private-marker"
            return result

        monkeypatch.setattr(device, "answer", answer)
        mark = len(b.rig.bench.received_limits)
        c.command(uuid.uuid4().hex, "app_control", c.requests.intent().revision)
        await c.tick()
        assert j.fault.classification() == "owner_release_unconfirmed"
        saved = j.get("managed_release_failure")
        assert saved["positive_verified"] is False
        assert saved["rollback_verified"] is (not rollback_future)
        phases = saved["release_timing"]
        assert phases == protocol_snapshot(c)["charger"]["release_timing"]
        assert phases["preflight"] is None
        positive, rollback = phases["positive"], phases["rollback"]
        assert positive["outcome"] == "future" and positive["offsets_ms"] == [150] * 3
        assert positive["attempts"] == 3 and positive["elapsed_ms"] >= 490
        assert positive["clock_source"] == "synchronized"
        assert rollback["outcome"] == ("future" if rollback_future else "verified")
        assert rollback["offsets_ms"] == ([150] * 3 if rollback_future else [-50])
        assert "private-marker" not in json.dumps(phases)
        assert b.rig.bench.received_limits[mark:] == [32, 0] and device.effective_limit() == 0
