# Modified for the standalone iCS proxy repository.
"""Real cloud refusals must drain their genuine lifecycle and recover later owner charging."""

import copy
import uuid
from contextlib import AsyncExitStack

import pytest

from ics_proxy_core.engine import managed_start_delivery
from ics_proxy_core.engine.managed import ManagedController
from tests import managed_rig as mp
from tests.charge_rig import ChargeRig
from tests.cloud_start_helpers import StartReplyBench, two_later_sessions
from tests.current_rig import commissioned
from tests.handover_helpers import crash
from tests.model_tls_support import model_tls as model_tls
from tests.model_tls_support import tls_for_case
from tests.native_peer_failures import InterruptedNativePeer
from tests.prototype_rig import BOOT, START
from tests.recovery_barriers import require_zero_held
from tests.runtime_rig import until
from tests.test_managed_stop_reply_recovery import pause
from tests_model.catalog import input_digest
from tests_model.review_cases import cloud_start_candidates


# Intent: explicit cloud refusal or denied authorization recovers through every closure/Pause/replacement order.
# Why: an initial zero hold is incomplete coverage unless real Stop delivery and two later sessions also succeed.
@pytest.mark.parametrize("case", cloud_start_candidates(), ids=lambda case: case.identifier)
async def test_cloud_start_recovery_sequences(tmp_path, model_tls, unused_tcp_port, monkeypatch, record_property, case):
    monkeypatch.setattr(managed_start_delivery, "RETRY_INTERVAL", 0.01)
    events, complete = [], False
    async with commissioned(
        tmp_path,
        tls_for_case(tmp_path, model_tls),
        unused_tcp_port,
        monkeypatch,
        case.selected,
        owner_tag="APP_OWNER",
        bench_type=StartReplyBench,
        native_peer=InterruptedNativePeer,
    ) as b:
        stack = AsyncExitStack()
        try:
            rig, s, c, sock = b.rig, b.session, b.controller, b.charger
            original_plans, original_config = (
                copy.deepcopy(rig.bench.firmware.plans),
                copy.deepcopy(rig.peer.configuration),
            )
            rig.bench.start_replies = (
                ["error"] * (1 if case.fault == "error-once" else 2)
                if case.fault.startswith("error-")
                else [case.fault]
            )
            tag = "NATIVE_TIMER"
            if case.source == "local":
                c.command(uuid.uuid4().hex, "start", c.requests.intent().revision)
                await c.charging.settle()
                tag = mp.starts(rig)[-1][3]["idTag"]
            expected_starts = len(mp.starts(rig))
            response = await rig.bench.call(sock, uuid.uuid4().hex, "StartTransaction", START | {"idTag": tag})
            assert response[0] == 3
            local = response[2]["transactionId"]
            rig.peer.plan_session = (local, 9 if case.source == "daily" else 987654)
            rig.peer.permission_enabled = case.demand
            rig.bench.cp, rig.bench.connection = ("C", "Charging") if case.demand else ("B", "Plug")
            rig.bench.firmware.requested_current = case.selected if case.demand else 0
            await until(lambda: s.journal.vendor_id(local) is not None and s.journal.next_delivery() is None)
            starts = [f for f in rig.bench.lifecycle_wires if f[2] == "StartTransaction"]
            expected_attempts = 2 if case.fault == "error-once" else 3 if case.fault == "error-twice" else 1
            assert len(starts) == expected_attempts and len({f[1] for f in starts}) == 1
            if not case.fault.startswith("error-"):
                fault = s.journal.get("managed_control_fault")
                assert fault and s.journal.get("control")["inhibit"]
                # Cloud acknowledgement commits before its separate zero RPC/composite confirmation completes.
                await until(
                    lambda: (
                        rig.bench.firmware.effective_limit() == 0
                        and s.gateway.controls.ready
                        and s.gateway.controls.desired() == 0
                    )
                )
                assert rig.bench.firmware.effective_limit() == 0 and s.journal.get("managed_control_fault")
                assert s.journal.get("managed_control_fault") == fault
            zero_mark = len(rig.bench.device_calls)
            for event in case.events:
                if event == "close":
                    rig.peer.permission_enabled = False
                    rig.bench.firmware.requested_current = 0
                    assert (
                        await rig.bench.call(
                            sock,
                            uuid.uuid4().hex,
                            "StopTransaction",
                            {
                                "transactionId": local,
                                "timestamp": "2026-01-01T00:01:00Z",
                                "meterStop": 1100,
                            },
                        )
                    )[0] == 3
                    rig.peer.plan_session = None
                    await until(lambda: s.journal.next_delivery() is None)
                elif event == "pause":
                    await pause(c)
                else:
                    await c.charging.close()
                    await crash(s)
                    await stack.aclose()
                    stack = AsyncExitStack()
                    s = mp.managed_session(rig)
                    await s.start()
                    c = ManagedController(s)
                    sock = await stack.enter_async_context(rig.charger(s))
                    assert (await rig.bench.call(sock, uuid.uuid4().hex, "BootNotification", BOOT))[0] == 3
                    await until(lambda: s.gateway.controls.ready and s.gateway.vendor_registration == "Accepted")
                if not case.fault.startswith("error-"):
                    require_zero_held(rig, zero_mark)
                events.append(event)
                assert c.current.selected() == case.selected
                assert rig.bench.firmware.plans == original_plans and rig.peer.configuration == original_config
            stops = [f for f in rig.bench.lifecycle_wires if f[2] == "StopTransaction"]
            assert len(stops) == 1 and stops[0][3]["transactionId"] == s.journal.vendor_id(local)
            await pause(c)
            assert (await mp.healthy(c))["local_hold_verified"]
            assert s.journal.get("managed_control_fault") is None
            if not case.fault.startswith("error-"):
                require_zero_held(rig, zero_mark)
            rig.bench.fixed_vendor = None
            await two_later_sessions(
                ChargeRig(rig, s, c, sock), selected=case.selected, original_starts=expected_starts
            )
            assert events == list(case.events)
            complete = True
        finally:
            await stack.aclose()
            record_property("model_case", case.identifier)
            record_property("model_family", "cloud_start_recovery")
            record_property("model_input_sha256", input_digest("cloud_start_recovery", case))
            record_property("completed_events", events)
            record_property("suffix_complete", complete)
