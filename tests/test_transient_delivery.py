# Modified for the standalone iCS proxy repository.
"""Retry correlated temporary cloud errors against exact independent TLS lifecycle evidence."""

import sqlite3
from types import SimpleNamespace

import pytest

from ics_proxy_core.engine import store, transient_delivery
from ics_proxy_core.engine.gateway import decode
from ics_proxy_core.engine.managed_release_wait import queued_known_stops
from ics_proxy_core.engine.managed_stop_delivery import REJECTION
from ics_proxy_core.engine.store import RecoveryRequiredError, encoded
from ics_proxy_core.frames import build_call_error
from tests.observation_helpers import ObservationTLS, observation_payload
from tests.prototype_rig import START
from tests.tls_support import tls as tls


class TemporaryRefusalPeer(ObservationTLS):
    """Leave cloud ledger replies independent and refuse only the selected actual reports."""

    refused_action = ""
    remaining_errors = 0

    # Simulate the vendor responses without contacting a real server.
    async def vendor_handler(self, connection):
        peer = self

        class Filter:
            # Expose the fixture transport as the runtime reader.
            async def __aiter__(self):
                async for raw in connection:
                    frame = decode(raw)
                    if frame[0] == 2 and frame[2] == peer.refused_action and peer.remaining_errors:
                        peer.remaining_errors -= 1
                        peer.cloud_calls.append(frame)
                        await connection.send(build_call_error(frame[1], "InternalError", "temporary backend refusal"))
                    else:
                        yield raw

            # Feed outgoing frames through the vendor fixture and retain the reply.
            async def send(self, raw):
                await connection.send(raw)

        await super().vendor_handler(Filter())


# Advance the wall and elapsed clocks together to step over the retry windows.
def clocks(monkeypatch):
    clock = {"wall": 1000.0, "elapsed": 50.0}
    monkeypatch.setattr(
        transient_delivery, "time", SimpleNamespace(time=lambda: clock["wall"], monotonic=lambda: clock["elapsed"])
    )
    return clock


# Create the exact mapped session and queued report used to exercise replay.
async def queue_report(peer, action):
    local = (await peer.call("start", "StartTransaction", START))[2]["transactionId"]
    await peer.flush()
    payload = (
        {"transactionId": local, "meterStop": 1300, "timestamp": "2026-01-01T00:02:00Z"}
        if action == "StopTransaction"
        else observation_payload("meter-transaction", local)[1]
    )
    assert (await peer.call("original", action, payload))[0] == 3
    assert (
        await peer.call("tail", "StatusNotification", {"connectorId": 1, "status": "Available", "errorCode": "NoError"})
    )[0] == 3
    return peer.j.next_delivery(), peer.j.vendor_id(local)


# Intent: Retain report order, transaction mapping and retry counts across service replacement.
# Why: A transient vendor error must neither reorder lifecycle reports nor reset the retry budget.
@pytest.mark.parametrize("action", ["StopTransaction", "MeterValues"])
@pytest.mark.parametrize("terminal", [False, True], ids=["recovered", "exhausted"])
async def test_transient_retry_preserves_mapping_fifo_and_budget_across_replacement(
    tmp_path, tls, monkeypatch, action, terminal
):
    clock = clocks(monkeypatch)
    async with TemporaryRefusalPeer(tmp_path / "reports.db", tls) as peer:
        original, vendor = await queue_report(peer, action)
        if action == "StopTransaction":
            assert queued_known_stops(peer.j)
        peer.refused_action = action
        peer.remaining_errors = 3 if terminal else 2
        for expected_errors in (1, 2):
            await peer.flush()
            assert peer.j.next_delivery() == original
            record = peer.j.db.execute("SELECT * FROM transient_delivery_retries").fetchone()
            assert record["token"] == original.token and record["errors"] == expected_errors
            assert not peer.j.db.execute("SELECT 1 FROM delivery_replies").fetchone()
            assert not peer.j.db.execute("SELECT 1 FROM rejected_observations").fetchone()
            assert not any(frame[2] == "StatusNotification" for frame in peer.cloud_calls)
            if action == "StopTransaction":
                assert not queued_known_stops(peer.j)

            # Keep the attempt count and deadline through process replacement. A backward wall step is capped.
            await peer.replace(restart=True, boot=True)
            clock["wall"] -= 100
            await peer.flush()
            assert sum(frame[2] == action for frame in peer.cloud_calls) == expected_errors
            assert peer.j.db.execute("SELECT * FROM transient_delivery_retries").fetchone() == record
            delay = transient_delivery.RETRY_INTERVAL * expected_errors
            clock["elapsed"] += delay
            clock["wall"] += 100 + delay

        if terminal and action == "StopTransaction":
            with pytest.raises(RecoveryRequiredError):
                await peer.flush()
            assert peer.j.next_delivery().state == "rejected"
            assert peer.j.get(REJECTION)["delivery_token"] == original.token
            assert not any(frame[2] == "StatusNotification" for frame in peer.cloud_calls)
        else:
            await peer.flush()
            assert peer.j.next_delivery() is None
            assert peer.cloud_calls[-1][2] == "StatusNotification"
        wires = [frame for frame in peer.cloud_calls if frame[2] == action]
        assert wires == [[2, original.token, action, original.payload | {"transactionId": vendor}]] * 3
        assert not peer.j.db.execute("SELECT 1 FROM transient_delivery_retries").fetchone()
        archive = peer.j.db.execute("SELECT token,vendor,payload FROM rejected_meter_payloads").fetchone()
        if terminal and action == "MeterValues":
            assert tuple(archive) == (original.token, vendor, encoded(original.payload))
            assert peer.j.db.execute("SELECT code FROM rejected_observations").fetchone()[0] == "InternalError"
        else:
            assert archive is None


# Intent: Settle a correlated transient refusal locally if the first journal write fails.
# Why: A journal interruption must not erase the actual reply or immediately retransmit the report.
async def test_failed_retry_write_preserves_saved_error_for_local_settlement(tmp_path, tls, monkeypatch):
    clock = clocks(monkeypatch)
    async with TemporaryRefusalPeer(tmp_path / "retry.db", tls) as peer:
        original, _ = await queue_report(peer, "StopTransaction")
        peer.refused_action = original.action
        peer.remaining_errors = 1
        peer.j.db.execute(
            "CREATE TEMP TRIGGER refuse_retry BEFORE INSERT ON transient_delivery_retries "
            "BEGIN SELECT RAISE(ABORT,'synthetic retry write failure'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="synthetic retry write failure"):
            await peer.flush()
        assert peer.j.next_delivery().state == "inflight"
        assert peer.j.outcomes.delivery().uncertain is False
        assert peer.j.db.execute("SELECT token FROM delivery_replies").fetchone()[0] == original.token
        peer.j.db.execute("DROP TRIGGER refuse_retry")
        await peer.replace(restart=True, boot=True)
        await peer.flush()
        assert peer.j.next_delivery() == original
        assert sum(frame[2] == original.action for frame in peer.cloud_calls) == 1
        clock["elapsed"] += transient_delivery.RETRY_INTERVAL
        await peer.flush()
        assert peer.j.next_delivery() is None
        assert sum(frame[2] == original.action for frame in peer.cloud_calls) == 2


# Intent: Bound the stored raw meter payloads independently of the rejection summaries.
# Why: Recent rejected values should remain diagnosable without unbounded storage.
async def test_rejected_meter_payloads_rotate_separately_from_rejection_digests(tmp_path, tls, monkeypatch):
    monkeypatch.setattr(store, "REJECTED_METER_CAPACITY", 1)
    async with ObservationTLS(tmp_path / "archive.db", tls) as peer:
        local = (await peer.call("start", "StartTransaction", START))[2]["transactionId"]
        await peer.flush()
        original = []
        for number in range(2):
            action, payload = observation_payload("meter-transaction", local)
            payload["meterValue"][0]["sampledValue"][0]["value"] = str(1200 + number)
            assert (await peer.call(f"meter-{number}", action, payload))[0] == 3
            original.append(peer.j.next_delivery())
            peer.reject_report = True
            await peer.flush()
            assert peer.j.next_delivery() is None
        rows = peer.j.db.execute("SELECT token, payload FROM rejected_meter_payloads").fetchall()
        assert [tuple(row) for row in rows] == [(original[1].token, encoded(original[1].payload))]
        digests = peer.j.db.execute("SELECT token, digest FROM rejected_observations ORDER BY rowid").fetchall()
        assert [tuple(row) for row in digests] == [(item.token, store.fingerprint(item.payload)) for item in original]
