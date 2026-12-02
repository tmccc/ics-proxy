# Modified for the standalone iCS proxy repository.
"""Whole-release effects survive a later transport failure and genuine zero rollback."""

import asyncio
import copy
import json
import time
from contextlib import AsyncExitStack
from types import SimpleNamespace

import pytest

from ics_proxy_core.engine import recovery_control
from ics_proxy_core.engine.managed import ManagedController
from ics_proxy_core.engine.recovery_contracts import FailureKind, Prerequisite, WireReply
from tests.handover_helpers import crash
from tests.managed_rig import healthy, introduced, managed_session, starts
from tests.native_schedule_support import timer_bench
from tests.runtime_rig import until
from tests.tls_support import tls as tls

pytestmark = pytest.mark.asyncio


# Intent: an otherwise matching ordinary source that ages out after an accepted write can recover at verified zero.
# Intent: Restore verified zero and retry when only the source age changes after a positive reply.
# Why: Elapsed time alone must not latch a fault if the same owner can verify rollback.
async def test_accepted_ordinary_release_retries_after_source_ages(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with timer_bench(tmp_path, tls, unused_tcp_port) as b, AsyncExitStack() as replacements:
        await b.c.charging.close()
        await crash(b.session)
        b.session = managed_session(b.rig)
        await b.session.start()
        b.c = ManagedController(b.session)
        b.sock = await replacements.enter_async_context(b.rig.charger(b.session))
        await introduced(b.rig, b.session, b.sock, "age-after-acknowledgement")
        c, g, j = b.c, b.session.gateway, b.session.journal
        offset = 0.0
        attempts = []
        original_hook = b.rig.bench.before_reply
        monkeypatch.setattr(
            recovery_control, "time", SimpleNamespace(time=time.time, monotonic=lambda: time.monotonic() + offset)
        )

        # Age only the native evidence used to authorize the first positive SetChargingProfile.
        async def age_source_after_positive(action, payload):
            nonlocal offset
            limit = c.current.selected()
            if not attempts and action == "SetChargingProfile" and b.device.effective_limit() == limit:
                assert g.controls.release_attempt is not None
                attempts.append(g.controls.release_attempt)
                offset = 5.1
            if original_hook is not None:
                await original_hook(action, payload)

        monkeypatch.setattr(b.rig.bench, "before_reply", age_source_after_positive)
        await c.tick()
        [attempt] = attempts
        result = attempt.result()
        assert result.pending is not None and result.pending.reason is Prerequisite.SOURCE_EXPIRED
        assert result.effects.positive_reply is WireReply.ACCEPTED and result.effects.zero_verified
        assert b.device.effective_limit() == 0 and j.get("managed_control_fault") is None
        offset = 0
        assert (await healthy(c))["station_ceiling_a"] == c.current.selected()
        assert not b.stops() and not starts(b.rig)


# Intent: a positive profile applied before an unsent composite remains a possible effect after verified rollback.
# Why: whole-attempt dispatch facts cannot be replaced by the last RPC's transport failure or a later zero result.
async def test_applied_positive_then_unsent_composite_keeps_release_fault(tmp_path, tls, unused_tcp_port, monkeypatch):
    async with (
        timer_bench(tmp_path, tls, unused_tcp_port) as b,
        AsyncExitStack() as replacements,
    ):
        plan, configuration = copy.deepcopy(b.device.plans[9]), copy.deepcopy(b.rig.peer.configuration)
        # A replacement introduction starts ordinary automatic idle restoration under its verified zero.
        await b.c.charging.close()
        await crash(b.session)
        b.session = managed_session(b.rig)
        await b.session.start()
        b.c = ManagedController(b.session)
        b.sock = await replacements.enter_async_context(b.rig.charger(b.session))
        await introduced(b.rig, b.session, b.sock, "cf05-positive-composite-counter")
        c, g, j = b.c, b.session.gateway, b.session.journal
        intent, selected = c.requests.intent(), c.current.selected()
        epoch, boot, revision = g._charger_epoch, g.boot_observation, g.controls._revision
        assert intent.mode == "app" and boot is not None and c.released_epoch != epoch
        assert g.controls.ready and g.controls.desired() == b.device.effective_limit() == 0
        wire = len(b.rig.bench.device_calls)
        original_sender, original_hook = g.charger.sender, b.rig.bench.before_reply
        assert original_sender is not None
        witness = {}
        zero_seen, release_zero = asyncio.Event(), asyncio.Event()

        # Fail only the real socket sender for the first post-positive composite, before forwarding any bytes.
        async def composite_transport_failure(text):
            frame = json.loads(text)
            attempt = g.controls.release_attempt
            if (
                not witness
                and frame[0] == 2
                and frame[2] == "GetCompositeSchedule"
                and attempt is not None
                and attempt.purpose == "automatic"
                and attempt.positive_may_have_dispatched
                and attempt.ticket == g.controls._release_ticket == j.get("control", {}).get("ticket")
            ):
                assert not attempt.finished and not attempt.cancelled and not attempt.positive_confirmed
                assert attempt.intent == intent and not attempt.known_unsent()
                assert c.requests.intent() == intent and c.requests.pending_return() is None
                assert j.active() is None and c.ordinary.active()
                assert g._charger_epoch == epoch and g.boot_observation == boot
                assert g.controls._revision == revision and b.session.book.before_positive_release is not None
                positives = [
                    item
                    for item in b.rig.bench.device_calls[wire:]
                    if item[2] == "SetChargingProfile"
                    and item[3]["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"] > 0
                ]
                assert len(positives) == 1
                assert (
                    positives[0][3]["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"]
                    == selected
                )
                assert b.device.effective_limit() == selected
                # Reaching this actual composite sender also proves _cap consumed the genuine Accepted Set reply.
                witness.update(attempt=attempt, composite_token=frame[1], positive=copy.deepcopy(positives[0]))
                raise OSError("independent test transport failed before forwarding this composite frame")
            await original_sender(text)

        # Observe the independent firmware's actual rollback zero before allowing its genuine acknowledgement.
        async def hold_rollback_zero(action, payload):
            if action == "SetChargingProfile" and witness:
                limit = payload["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"]
                if limit == 0:
                    zero_seen.set()
                    async with asyncio.timeout(5):
                        await release_zero.wait()
            if original_hook is not None:
                await original_hook(action, payload)

        g.charger.sender = composite_transport_failure
        b.rig.bench.before_reply = hold_rollback_zero
        driving = asyncio.create_task(c.tick())
        try:
            await asyncio.wait_for(zero_seen.wait(), 5)
            attempt = witness["attempt"]
            assert g.controls.release_attempt is attempt and not attempt.finished
            assert attempt.positive_may_have_dispatched and not attempt.positive_confirmed
            assert attempt.zero_may_have_dispatched and not attempt.zero_confirmed
            assert not attempt.known_unsent() and not driving.done()
            assert b.device.effective_limit() == 0 and not release_zero.is_set()
            assert not any(item[1] == witness["composite_token"] for item in b.rig.bench.device_calls)
            assert j.get("control")["ticket"] == attempt.ticket
            assert j.get("control")["inhibit"] is True and j.get("control")["uncertain"] is True
            assert not g.controls.ready and c.released_epoch != epoch
            release_zero.set()
            status = await asyncio.wait_for(driving, 5)
            await until(lambda: not g.controls._operations and not g.charger._pending)
            assert attempt.finished and not attempt.cancelled and g.controls.release_attempt is None
            assert attempt.positive_may_have_dispatched and not attempt.positive_confirmed
            assert attempt.zero_may_have_dispatched and attempt.zero_confirmed
            result = attempt.result()
            assert not attempt.known_unsent() and result.pending is None and not result.published
            assert result.failure_kind is FailureKind.TRANSPORT and result.effects.positive_reply is WireReply.ACCEPTED
            assert result.effects.positive_dispatched and result.effects.zero_verified
            assert not any(item[1] == witness["composite_token"] for item in b.rig.bench.device_calls)
            sent = b.rig.bench.device_calls[wire:]
            assert sum(item[2] == "SetChargingProfile" for item in sent) == 2
            assert any(item[2] == "GetCompositeSchedule" for item in sent)
            assert b.device.effective_limit() == 0
            fault = copy.deepcopy(j.get("managed_control_fault"))
            assert fault["classification"] == "owner_release_unconfirmed", status
            assert j.get("control")["inhibit"] is True and j.get("control")["uncertain"] is True
            assert c.released_epoch != epoch and c.requests.intent() == intent and c.current.selected() == selected
            assert b.device.plans == {9: plan} and b.rig.peer.configuration == configuration
            assert not b.stops() and not starts(b.rig)
            # A subsequent real observation may verify the hold, but cannot retire this possible-positive fault.
            await c.tick()
            assert j.get("managed_control_fault") == fault
            assert attempt.positive_may_have_dispatched and attempt.zero_confirmed and not attempt.known_unsent()
            assert b.device.effective_limit() == 0 and c.released_epoch != epoch
            assert c.requests.intent() == intent and c.current.selected() == selected
            assert b.device.plans == {9: plan} and b.rig.peer.configuration == configuration
            assert not b.stops() and not starts(b.rig)
        finally:
            release_zero.set()
            b.rig.bench.before_reply = original_hook
            if not driving.done():
                driving.cancel()
            await asyncio.gather(driving, return_exceptions=True)
            # Restore the same live sender only after an owned child has left its transport sequence.
            if g.controls._operations:
                await b.session.runtime.close()
                await asyncio.gather(*tuple(g.controls._operations), return_exceptions=True)
            if g.charger.sender is composite_transport_failure:
                g.charger.sender = original_sender
