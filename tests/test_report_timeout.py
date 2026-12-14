"""A missing report answer must not keep retiring a functioning cloud connection."""

import asyncio
from types import SimpleNamespace

import pytest
from websockets.asyncio.server import serve

from ics_proxy_core.engine import transient_delivery
from ics_proxy_core.engine.gateway import decode
from ics_proxy_core.engine.managed_view import delivery_counts
from ics_proxy_core.engine.security import TRANSPORT_LOG
from ics_proxy_core.frames import build_call, build_call_result
from tests.observation_helpers import observation_payload
from tests.prototype_rig import START
from tests.runtime_rig import Bench, until
from tests.tls_support import admission as admission
from tests.tls_support import tls as tls


# Intent: withhold the head reply, verify continued heartbeats, then answer the original or its exact retry.
# Why: slow reports cannot justify losing Boot, reordering a Stop or latching a charging fault.
@pytest.mark.parametrize("action", ["MeterValues", "StatusNotification", "StopTransaction"])
@pytest.mark.parametrize("late", [False, True])
async def test_report_delay_preserves_connection_and_order(tmp_path, tls, admission, monkeypatch, action, late):
    bench = Bench(tmp_path / "report.db", tls, admission)
    clock = {"now": 1000.0}
    monkeypatch.setattr(
        transient_delivery, "time", SimpleNamespace(time=lambda: clock["now"], monotonic=lambda: clock["now"])
    )
    pending = []
    resume = False

    # Hold real replies only after the independent cloud has processed the original report.
    async def vendor(connection):
        class Filter:
            # Track the selected wire token separately from the runtime's pending table.
            async def __aiter__(self):
                async for raw in connection:
                    frame = decode(raw)
                    if frame[0] == 2 and frame[2] == action:
                        pending.append(frame)
                    yield raw

            # All other calls, including heartbeats, keep their real replies.
            async def send(self, raw):
                frame = decode(raw)
                if resume or not pending or frame[1] != pending[0][1]:
                    await connection.send(raw)

        await bench.vendor(Filter())

    try:
        async with serve(
            vendor, "127.0.0.1", 0, ssl=bench.server_tls, subprotocols=["ocpp1.6"], logger=TRANSPORT_LOG
        ) as cloud:
            runtime = await bench.start(cloud.sockets[0].getsockname()[1])
            async with bench.charger() as sock:
                await bench.boot(sock)
                await until(lambda: runtime.vendor_registered)

                # Keep the charger receiver alive while the real runtime acknowledges local reports.
                async def report(token, name, payload):
                    await sock.send(build_call(token, name, payload))
                    async with asyncio.timeout(3):
                        while True:
                            frame = decode(await sock.recv())
                            if frame[0] != 2:
                                assert frame[:2] == [3, token]
                                return frame[2]
                            await sock.send(build_call_result(frame[1], bench.firmware.answer(frame[2], frame[3])))

                local = (await report("start", "StartTransaction", START))["transactionId"]
                await until(lambda: bench.store.vendor_id(local) is not None)
                if action != "StopTransaction":
                    kind = "meter-transaction" if action == "MeterValues" else "status-timed"
                    await report("first", *observation_payload(kind, local))
                await report(
                    "stop",
                    "StopTransaction",
                    {"transactionId": local, "timestamp": "2026-01-01T00:02:00Z", "meterStop": 1300},
                )
                if action == "StopTransaction":
                    await report("tail", *observation_payload("status-untimed", local))
                await until(lambda: runtime.status.heartbeats > 0 or len(bench.connections) > 1)
                assert len(bench.connections) == len(pending) == 1 and runtime.status.heartbeats > 0
                assert not runtime.status.delivery_blocked and runtime.vendor_registered
                assert bench.store.db.execute("SELECT count(*) FROM outbox").fetchone()[0] == 2
                wait = delivery_counts(bench.store)["cloud_report_delay"]
                assert wait["action"] == action and wait["timeouts"] == 1
                resume = True
                if late:
                    for _ in range(2):
                        await bench.connections[0].send(build_call_result(pending[0][1], {}))
                else:
                    clock["now"] += 5
                await until(lambda: bench.store.next_delivery() is None)
                assert len(bench.connections) == 1 and pending == [pending[0]] * (1 if late else 2)
                assert not delivery_counts(bench.store).get("cloud_report_delay")
                assert not runtime.status.delivery_blocked
    finally:
        await bench.close()


# Intent: retain the exact retry count and deadline over replacement and a backward wall clock step.
# Why: reconnection must neither cause a hot loop nor strand a valid Stop behind a lost answer.
async def test_silent_head_restart_and_persistent_delay(tmp_path, tls, monkeypatch):
    from tests.observation_helpers import ObservationTLS
    from tests.test_transient_delivery import clocks, queue_report

    clock = clocks(monkeypatch)

    class Silent(ObservationTLS):
        # Suppress only the answer to the chosen head on each synthetic connection.
        async def vendor_handler(self, connection):
            owner = self

            class Filter:
                # Leave the original cloud ledger in charge of all answered calls.
                async def __aiter__(self):
                    async for raw in connection:
                        frame = decode(raw)
                        if frame[0] == 2 and frame[2] == "StopTransaction" and not owner.resume:
                            owner.cloud_calls.append(frame)
                        else:
                            yield raw

                # Forward the independent replies on the original socket.
                async def send(self, raw):
                    await connection.send(raw)

            await super().vendor_handler(Filter())

    async with Silent(tmp_path / "restart.db", tls) as peer:
        from ics_proxy_core.engine.managed_release_wait import queued_known_stops

        peer.resume = False
        await queue_report(peer, "StopTransaction")
        original = peer.j.next_delivery()
        for attempts in range(1, 4):
            peer.g.vendor.timeout = 0.15
            await peer.flush()
            assert peer.j.next_delivery().token == original.token
            wait = delivery_counts(peer.j)["cloud_report_delay"]
            assert wait["timeouts"] == attempts and wait["persistent"] is (attempts == 3)
            await peer.replace(restart=True, boot=True)
            assert not queued_known_stops(peer.j)
            clock["wall"] -= 3600
            await peer.flush()
            assert sum(f[2] == "StopTransaction" for f in peer.cloud_calls) == attempts
            assert not any(f[2] == "StatusNotification" for f in peer.cloud_calls)
            clock["wall"] += 3600
            clock["elapsed"] += 5 * 2 ** (attempts - 1)
        peer.resume = True
        await peer.flush()
        assert peer.j.next_delivery() is None and not peer.cloud_errors
        assert [f[1] for f in peer.cloud_calls if f[2] == "StopTransaction"] == [original.token] * 4


# Intent: verify that a delayed meter report remains visible while a real managed charge continues.
# Why: a slow observation is not physical uncertainty and must never initiate a protective Stop.
async def test_managed_delay_does_not_latch_charging_fault(tmp_path, tls, unused_tcp_port, monkeypatch):
    from tests.charge_rig import positive_flow, ready
    from tests.managed_rig import healthy

    async with ready(tmp_path, tls, unused_tcp_port, monkeypatch) as test:
        c, j, bench = test.controller, test.session.journal, test.rig.bench
        local = await positive_flow(test, "daily")
        assert (await healthy(c))["station_ceiling_a"] == 6
        test.session.gateway.vendor.timeout = 0.2
        send, held = bench.cloud.send, []

        # Observe the meter reply on the physical loopback connection before the proxy receives it.
        async def delay(raw):
            frame = decode(raw)
            if frame[0] == 3 and any(f[1:3] == [frame[1], "MeterValues"] for f in bench.calls):
                held.append(raw)
                return
            await send(raw)

        monkeypatch.setattr(bench.cloud, "send", delay)
        await bench.call(test.charger, "meter", *observation_payload("meter-transaction", local))
        await until(lambda: bool(delivery_counts(j).get("cloud_report_delay")))
        view = await c.tick()
        assert view["cloud_report_delay"]["action"] == "MeterValues"
        assert view["current_a"] == 6 and view["cloud_connected"] and not j.fault.latched()
        assert len(held) == 1 and bench.firmware.effective_limit() == 6
        await send(held[0])
        await until(lambda: j.next_delivery() is None)
        assert "cloud_report_delay" not in await healthy(c)
        assert j.active() == local and not j.fault.latched()
