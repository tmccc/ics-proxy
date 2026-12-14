"""Correlate supported vendor write answers on the original physical socket."""

import asyncio
import json

import pytest

from ics_proxy_core import commands
from ics_proxy_core.engine.gateway import decode
from ics_proxy_core.frames import build_call_result
from tests.charge_rig import positive_flow, ready
from tests.managed_rig import healthy
from tests.tls_support import tls as tls


# Intent: deliver the original charger response only after the vendor command received an error.
# Why: delayed proof may settle its own uncertainty but must never replay the write or discharge unrelated faults.
@pytest.mark.parametrize("action", ["SetChargingProfile", "DataTransfer"])
@pytest.mark.parametrize("case", ["early", "latched", "refused", "different-boot", "other-fault", "malformed"])
async def test_exact_late_vendor_reply(tmp_path, tls, unused_tcp_port, monkeypatch, action, case):
    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as test:
        c, g, j, bench = test.controller, test.session.gateway, test.session.journal, test.rig.bench
        if action == "DataTransfer":
            local = await positive_flow(test, "daily")
            await healthy(c)
            payload = {
                "vendorId": "IoCharger",
                "messageId": "setTransaction",
                "data": json.dumps({"transactionId": j.vendor_id(local), "eco": "Fast"}),
            }
        else:
            payload = commands.set_charging_profile(1, commands.PURPOSE_TX_DEFAULT, 6, 112)
        g.charger.timeout = 0.2
        send = test.charger.send
        delayed = []
        marker = len(bench.device_calls)
        answer = bench.firmware.answer

        # Reject at the simulated device so the inventory remains consistent with the reply.
        def respond(name, body):
            if case == "refused" and name == action and not delayed:
                return {"status": "Rejected"}
            return answer(name, body)

        # Leave all other wire traffic, especially the protective hold, unmodified.
        async def delay(raw):
            frame = decode(raw)
            if frame[0] == 3 and not delayed and any(x[1:3] == [frame[1], action] for x in bench.device_calls[marker:]):
                delayed.append(frame)
                return
            await send(raw)

        monkeypatch.setattr(bench.firmware, "answer", respond)
        monkeypatch.setattr(test.charger, "send", delay)
        response = await bench.cloud_call("delayed-answer", action, payload)
        assert response[0] == 4 and len(delayed) == 1
        wire = delayed[0][1]
        row = j.db.execute("SELECT mutation FROM vendor_command_scope WHERE wire_request=?", (wire,)).fetchone()
        mutation = row[0]
        assert j.outcomes.vendor(mutation).state == "uncertain"
        if case == "other-fault":
            c.fault("owner_control_or_delivery_uncertain")
        if case != "early":
            async with asyncio.timeout(5):
                while not j.fault.latched() or bench.firmware.effective_limit() != 0:
                    await c.tick()
            assert j.fault.latched()
        limits = list(bench.received_limits)
        if case == "different-boot":
            g.boot_metadata_revision += 1
        result = delayed[0][2] if case != "malformed" else {"status": "Maybe"}
        await send(build_call_result(wire, result))
        await send(build_call_result(wire, result))
        # A later charger request is a wire barrier for both copies of the answer.
        await bench.call(test.charger, "answer-barrier", "Heartbeat", {})
        settled = case not in ("different-boot", "malformed")
        if settled:
            assert j.outcomes.vendor(mutation).state == "confirmed"
            assert not j.get("uncertain_vendor_command")
            assert j.outcomes.vendor(mutation).wire_result == ("Rejected" if case == "refused" else "Accepted")
        else:
            assert j.outcomes.vendor(mutation).state == "uncertain"
        assert j.fault.latched() == (not settled or case == "other-fault")
        assert sum(x[1] == wire for x in bench.device_calls) == 1
        assert bench.received_limits == limits
        if case != "early":
            assert bench.firmware.effective_limit() == 0
