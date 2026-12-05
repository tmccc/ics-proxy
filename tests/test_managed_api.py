# Modified for the standalone iCS proxy repository.
"""Authenticated real management sockets against the real controller and independent charger/native peers."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import ssl
import uuid
from contextlib import AsyncExitStack
from http import HTTPStatus
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from ics_proxy_core.engine import managed_api
from ics_proxy_core.engine.gateway import decode
from ics_proxy_core.engine.managed import ManagedController
from ics_proxy_core.engine.managed_api import ManagementServer, ManagementSettings
from ics_proxy_core.engine.managed_diagnostics import snapshot
from ics_proxy_core.engine.store import RecoveryRequiredError
from ics_proxy_core.engine.trial_session import ManagedRefusal
from tests.charge_rig import actual_stop, positive_flow, ready
from tests.current_rig import adjustable
from tests.managed_rig import healthy, introduced, managed_bench, managed_session, starts
from tests.management_peer import TOKEN, call
from tests.runtime_rig import until
from tests.tls_support import tls as tls


# Intent: a queued Pause wins against an earlier unprocessed Current request at the same observed revision.
# Why: ordinary work cannot acquire charger authority ahead of waiting restrictive work.
async def test_management_pause_overtakes_queued_current(tmp_path, tls, unused_tcp_port_factory, monkeypatch):
    async with adjustable(tmp_path, tls, unused_tcp_port_factory(), monkeypatch) as b:
        c = b.controller
        before = list(b.rig.bench.received_limits)
        published = {**await healthy(c), "running": True, "certificate_remaining_seconds": 86400}
        api = ManagementServer(ManagementSettings(19001, tmp_path / "unused", TOKEN), c, lambda: published)
        current, pause = uuid.uuid4().hex, uuid.uuid4().hex
        revision = c.requests.intent().revision
        status = api.read_only(uuid.uuid4().hex, "status")["result"]
        owner = status["management_owner"]
        assert status["canvas_owner"] == owner
        another_owner = ("1" if owner[0] != "1" else "2") + owner[1:]
        selection = {"id": current, "command": "set_current", "revision": revision, "current_a": 16}
        with pytest.raises(managed_api.UnavailableError, match="management owner has changed"):
            await api.dispatch(json.dumps({**selection, "management_owner": another_owner}))
        with pytest.raises(managed_api.SecurityError, match="management owner is invalid"):
            await api.dispatch(json.dumps({**selection, "management_owner": owner, "canvas_owner": another_owner}))
        assert c.requests.receipt(current)["state"] == "not_found"
        ordinary = asyncio.create_task(
            api.dispatch(json.dumps({**selection, "management_owner": owner})),
            eager_start=True,
        )
        restrictive = asyncio.create_task(
            api.dispatch(json.dumps({"id": pause, "command": "pause", "revision": revision})), eager_start=True
        )
        assert (await restrictive)["result"]["state"] == "accepted"
        with pytest.raises(RecoveryRequiredError):
            await ordinary
        assert c.requests.receipt(current)["state"] == "not_found"
        assert (await healthy(c))["local_hold_verified"]
        assert c.requests.receipt(pause)["state"] == "completed"
        assert b.rig.bench.received_limits[len(before) :] == [0]


# Intent: an ordinary client at its read limit leaves an authenticated owner's Pause available.
# Why: dashboard refreshes must never consume the separate budget for physically restricting the charger.
async def test_management_status_limit_leaves_pause_available(tmp_path, tls, unused_tcp_port_factory, monkeypatch):
    async with adjustable(tmp_path, tls, unused_tcp_port_factory(), monkeypatch) as b:
        c = b.controller
        published = {**await healthy(c), "running": True, "certificate_remaining_seconds": 86400}
        port = unused_tcp_port_factory()
        api = ManagementServer(ManagementSettings(port, tmp_path / "unused", TOKEN), c, lambda: published)
        await api.start()
        options = {
            "additional_headers": {"Authorization": "Bearer " + TOKEN},
            "subprotocols": ["ics-proxy.v1"],
            "proxy": None,
        }
        url = f"ws://127.0.0.1:{port}/management"
        try:
            async with connect(url, **options) as dashboard, connect(url, **options) as owner:
                before = list(b.rig.bench.received_limits)
                identifier = uuid.uuid4().hex
                now = 10.0
                with monkeypatch.context() as clock:
                    clock.setattr(managed_api, "time", SimpleNamespace(monotonic=lambda: now))
                    for _ in range(30):
                        assert (await call(dashboard, "status"))["ok"]
                    rejected = uuid.uuid4().hex
                    assert await call(dashboard, "status", id=rejected) == {
                        "id": rejected,
                        "ok": False,
                        "error": "not_ready",
                    }
                    assert (await call(owner, "status"))["ok"]
                    assert b.rig.bench.received_limits == before
                    pause = await call(owner, "pause", id=identifier, revision=c.requests.intent().revision)
                    assert pause["ok"] and pause["result"]["state"] == "accepted"
                    assert await call(dashboard, "status", id=rejected) == {
                        "id": rejected,
                        "ok": False,
                        "error": "not_ready",
                    }
                    now += 2.0
                    assert (await healthy(c))["local_hold_verified"]
                    receipt = (await call(owner, "receipt", request_id=identifier))["result"]
                    assert receipt["state"] == "completed"
                assert b.rig.bench.received_limits[len(before) :] == [0]
                assert not starts(b.rig)
        finally:
            await api.close()


# Intent: unexpected faults remain correlated, and a second priority connection can still admit Pause.
# Intent: Keep correlated, sanitized management responses and an independent Pause channel.
# Why: A broken read or occupied client slot must not sever command feedback or block Pause.
async def test_management_reports_unexpected_faults_and_retains_concurrent_pause(
    tmp_path, tls, unused_tcp_port_factory, monkeypatch, caplog
):
    async with adjustable(tmp_path, tls, unused_tcp_port_factory(), monkeypatch) as b:
        controller = b.controller
        published = {**await healthy(controller), "running": True, "certificate_remaining_seconds": 86400}
        port = unused_tcp_port_factory()
        api = ManagementServer(ManagementSettings(port, tmp_path / "unused", TOKEN), controller, lambda: published)
        await api.start()
        options = {"additional_headers": {"Authorization": "Bearer " + TOKEN}, "proxy": None}
        url = f"ws://127.0.0.1:{port}/management"
        original_read, original_command = api.read_only, controller.command

        # Simulate an unexpected read error containing details that must stay private.
        def failed_read(*args, **kwargs):
            raise ValueError("private fixture read failure")

        # Fail after command admission so the caller cannot assume it never executed.
        def failed_after_command(*args, **kwargs):
            original_command(*args, **kwargs)
            raise ValueError("private fixture write failure")

        try:
            async with connect(url, subprotocols=["ics-proxy.v1"], **options) as dashboard:
                read_id = uuid.uuid4().hex
                with monkeypatch.context() as failure:
                    failure.setattr(api, "read_only", failed_read)
                    assert await call(dashboard, "status", id=read_id) == {
                        "id": read_id,
                        "ok": False,
                        "error": "not_ready",
                    }
                assert api.read_only == original_read and (await call(dashboard, "status"))["ok"]
                priority = {**options, "subprotocols": ["ics-proxy.pause.v1"]}
                async with connect(url, **priority), connect(url, **priority) as second:
                    await until(lambda: len(api.pause_clients) == 2)
                    identifier = uuid.uuid4().hex
                    with monkeypatch.context() as failure:
                        failure.setattr(controller, "command", failed_after_command)
                        assert await call(
                            second, "pause", id=identifier, revision=controller.requests.intent().revision
                        ) == {"id": identifier, "ok": False, "error": "outcome_unknown"}
                assert (await healthy(controller))["local_hold_verified"]
                receipt = (await call(dashboard, "receipt", request_id=identifier))["result"]
                assert receipt["state"] == "completed"
                assert caplog.messages.count("Unexpected management request failure") == 2
                assert "private fixture" not in caplog.text
                assert not starts(b.rig)
        finally:
            await api.close()


# Intent: ordinary management connections leave an authenticated owner able to Pause.
# Why: the reserved Pause budget only helps after the owner can reach the queue.
@pytest.mark.parametrize("mode", ["idle", "busy", "busy-with-extra-reader"])
async def test_management_connections_leave_pause_available(tmp_path, tls, unused_tcp_port_factory, monkeypatch, mode):
    async with adjustable(tmp_path, tls, unused_tcp_port_factory(), monkeypatch) as b:
        c = b.controller
        published = {**await healthy(c), "running": True, "certificate_remaining_seconds": 86400}
        port = unused_tcp_port_factory()
        api = ManagementServer(ManagementSettings(port, tmp_path / "unused", TOKEN), c, lambda: published)
        await api.start()
        options = {
            "additional_headers": {"Authorization": "Bearer " + TOKEN},
            "subprotocols": ["ics-proxy.v1"],
            "proxy": None,
        }
        url = f"ws://127.0.0.1:{port}/management"
        release, entered, extra_entered = asyncio.Event(), asyncio.Event(), asyncio.Event()
        dashboard_requests, dispatch = 0, api.dispatch

        # Hold ordinary dashboard work after it has a connection, leaving the real Pause admission in place.
        async def delayed_dispatch(text, *, pause_only=False, context=None):
            nonlocal dashboard_requests
            if mode != "idle" and json.loads(text).get("command") == "status":
                dashboard_requests += 1
                if dashboard_requests == 4:
                    entered.set()
                if dashboard_requests == 5:
                    extra_entered.set()
                await release.wait()
            return await dispatch(text, pause_only=pause_only, context=context)

        try:
            async with connect(url, **options) as dashboard:
                status = (await call(dashboard, "status"))["result"]
                assert status["management_owner_binding"] is True
                assert status["management_owner"] == status["canvas_owner"]
                if mode == "idle":
                    refused_id = uuid.uuid4().hex
                    owner = status["management_owner"]
                    other_owner = ("1" if owner[0] != "1" else "2") + owner[1:]
                    pause_budget_before = len(api.recent_pauses)
                    refused = await call(
                        dashboard,
                        "pause",
                        id=refused_id,
                        revision=c.requests.intent().revision,
                        management_owner=other_owner,
                    )
                    assert refused == {"id": refused_id, "ok": False, "error": "not_ready"}
                    assert c.requests.receipt(refused_id)["state"] == "not_found"
                    assert len(api.recent_pauses) == pause_budget_before
            owner_options = {**options, "subprotocols": ["ics-proxy.pause.v1", "ics-proxy.v1"]}
            if mode == "busy-with-extra-reader":
                async with connect(url, **owner_options) as priority:
                    assert priority.subprotocol == "ics-proxy.pause.v1"
                    identifier = uuid.uuid4().hex
                    assert await call(priority, "status", id=identifier) == {
                        "id": identifier,
                        "ok": False,
                        "error": "not_ready",
                    }
                    await asyncio.wait_for(priority.wait_closed(), 2)
            else:
                owner_options = options
            monkeypatch.setattr(api, "dispatch", delayed_dispatch)
            async with AsyncExitStack() as clients:
                dashboards = [await clients.enter_async_context(connect(url, **options)) for _ in range(4)]
                if mode == "idle":
                    await until(lambda: len(api.idle) == 4)
                else:
                    for client in dashboards:
                        await client.send(json.dumps({"id": uuid.uuid4().hex, "command": "status"}))
                    await asyncio.wait_for(entered.wait(), 2)
                if mode == "busy-with-extra-reader":
                    extra = await clients.enter_async_context(connect(url, **options))
                    await extra.send(json.dumps({"id": uuid.uuid4().hex, "command": "status"}))
                    await asyncio.wait_for(extra_entered.wait(), 2)
                identifier = uuid.uuid4().hex
                owner_field = "canvas_owner" if mode == "idle" else "management_owner"
                async with connect(url, **owner_options) as owner:
                    reply = await call(
                        owner,
                        "pause",
                        id=identifier,
                        revision=c.requests.intent().revision,
                        **{owner_field: status[owner_field]},
                    )
                    assert reply["ok"] and reply["result"]["state"] == "accepted"
                    assert (await healthy(c))["local_hold_verified"]
                    assert c.requests.receipt(identifier)["state"] == "completed"
                    if mode != "idle":
                        await asyncio.wait_for(owner.wait_closed(), 2)
                    else:
                        await asyncio.wait_for(dashboards[0].wait_closed(), 2)
                        assert (dashboards[0].close_code, dashboards[0].close_reason) == (
                            1013,
                            "Idle connection replaced",
                        )
                        assert (await call(dashboards[-1], "status"))["ok"]
        finally:
            release.set()
            await api.close()


# Intent: authenticated status/history are passive, and duplicate Pause is one durable/physical operation.
# Why: UI refreshes and a lost network response must never introduce charger writes or repeat control.
async def test_real_management_socket_reads_and_idempotent_pause(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with managed_bench(tmp_path, tls, unused_tcp_port_factory()) as rig:
        session = managed_session(rig)
        await session.start()
        controller = ManagedController(session)
        rig.route_to_trial()
        async with rig.charger(session) as charger:
            await introduced(rig, session, charger, "api-boot")
            published = {**await healthy(controller), "running": True, "certificate_remaining_seconds": 86400}
            port = unused_tcp_port_factory()
            api = ManagementServer(
                ManagementSettings(port, tmp_path / "unused-secret", TOKEN), controller, lambda: published
            )
            await api.start()
            try:
                async with connect(
                    f"ws://127.0.0.1:{port}/management",
                    additional_headers={"Authorization": "Bearer " + TOKEN},
                    subprotocols=["ics-proxy.v1"],
                ) as socket:
                    before = list(rig.bench.received_limits)
                    status = (await call(socket, "status"))["result"]
                    assert status["healthy"] and status["api_version"] == 1
                    assert (await call(socket, "history"))["result"] == {"sessions": []}
                    assert rig.bench.received_limits == before
                    retired = await call(socket, "temporary_schedule", revision=0, start_epoch=1794384000)
                    assert retired["ok"] is False and retired["error"] == "invalid_request"
                    assert controller.requests.intent().revision == 0
                    assert session.journal.db.execute("SELECT COUNT(*) FROM managed_requests").fetchone()[0] == 0
                    assert rig.bench.received_limits == before
                    request = uuid.uuid4().hex
                    first = await call(socket, "pause", id=request, revision=0)
                    second = await call(socket, "pause", id=request, revision=0)
                    assert first["ok"] and second["ok"]
                    assert controller.requests.intent().revision == 1
                    pending = (await call(socket, "status"))["result"]
                    assert pending["desired_control"] == "paused" and not pending["healthy"]
                    published = {**await healthy(controller), "running": True, "certificate_remaining_seconds": 86400}
                    assert (await call(socket, "receipt", request_id=request))["result"]["state"] == "completed"
                    status = (await call(socket, "status"))["result"]
                    assert status["healthy"] and status["local_hold_verified"] and status["can_return"]

                    # Fail the real delivery pump after the last complete poll.
                    async def refuse_flush(*, can_send=None):
                        raise sqlite3.OperationalError("delivery storage unavailable")

                    runtime = session.runtime.status
                    with monkeypatch.context() as blocked:
                        blocked.setattr(session.gateway, "flush", refuse_flush)
                        await until(lambda: runtime.delivery_blocked_cause == "storage")
                        waiting = (await call(socket, "status"))["result"]
                        assert waiting["checked_at"] == status["checked_at"]
                        assert waiting["local_hold_verified"] and waiting["cloud_connected"]
                        assert not waiting["owner_control_enabled"]
                        assert not waiting["healthy"] and not waiting["local_healthy"]
                        assert not waiting["can_return"] and not waiting["can_start"]
                        assert waiting["state"] == "degraded"
                    await until(lambda: not runtime.delivery_blocked)
                    assert (await call(socket, "status"))["result"]["can_return"]
                    assert rig.bench.received_limits[len(before) :] == [0] and not starts(rig)
                    await socket.send(
                        '{"id":"' + uuid.uuid4().hex + '","command":"pause","command":"app_control","revision":1}'
                    )
                    assert json.loads(await socket.recv()) == {"ok": False, "error": "invalid_request"}
                    assert controller.requests.intent().mode == "paused"
            finally:
                await api.close()


# Intent: saved Current and Stop receipts remain replayable while a strict introduction refusal awaits storage.
# Why: an exact retry reads the original result and can never authorize a new charger write.
async def test_management_replays_bound_receipts_during_introduction_refusal(
    tmp_path, tls, unused_tcp_port_factory, monkeypatch
):
    async with adjustable(tmp_path, tls, unused_tcp_port_factory(), monkeypatch) as b:
        c, bench = b.controller, b.rig.bench
        published = {**await healthy(c), "running": True, "certificate_remaining_seconds": 86400}
        port = unused_tcp_port_factory()
        api = ManagementServer(ManagementSettings(port, tmp_path / "unused-token", TOKEN), c, lambda: published)
        await api.start()
        try:
            async with connect(
                f"ws://127.0.0.1:{port}/management",
                additional_headers={"Authorization": "Bearer " + TOKEN},
                subprotocols=["ics-proxy.v1"],
            ) as socket:
                current = {"id": uuid.uuid4().hex, "revision": c.requests.intent().revision, "current_a": 16}
                assert (await call(socket, "set_current", **current))["ok"]
                await c.current.settle()
                assert (await call(socket, "receipt", request_id=current["id"]))["result"]["state"] == "completed"

                local = await positive_flow(b, "daily")
                await healthy(c)
                target = c.session_stop.target()
                assert target is not None
                stop = {"id": uuid.uuid4().hex, "revision": c.requests.intent().revision, "target": target}
                assert (await call(socket, "stop_session", **stop))["ok"]
                await actual_stop(b, local)
                assert (await call(socket, "receipt", request_id=stop["id"]))["result"]["state"] == "completed"

                before = list(bench.device_calls)
                other_target = ("a" if target[0] != "a" else "b") + target[1:]
                pending = ManagedRefusal("native_authority_or_preservation_failed", {})
                with monkeypatch.context() as refusal:
                    refusal.setattr(b.session, "_introduction_refusal", pending)
                    for command, request, conflict in (
                        ("set_current", current, {"current_a": 20}),
                        ("stop_session", stop, {"target": other_target}),
                    ):
                        saved = (await call(socket, "receipt", request_id=request["id"]))["result"]
                        expected = {"id": request["id"], "ok": True, "result": saved}
                        assert await call(socket, command, **request) == expected
                        assert await call(socket, command, **(request | conflict)) == {
                            "id": request["id"],
                            "ok": False,
                            "error": "invalid_request",
                        }
                    fresh = uuid.uuid4().hex
                    assert await call(socket, "set_current", id=fresh, revision=stop["revision"], current_a=20) == {
                        "id": fresh,
                        "ok": False,
                        "error": "not_ready",
                    }
                    assert (await call(socket, "receipt", request_id=fresh))["result"]["state"] == "not_found"
                assert bench.device_calls == before
        finally:
            await api.close()


# Intent: a status read cannot restore control hints when it cannot read the outcome of a forwarded command.
# Why: a temporary journal read failure must never appear to resolve a live unanswered Stop.
async def test_management_withholds_authority_when_vendor_command_evidence_cannot_be_read(
    tmp_path, tls, unused_tcp_port_factory, monkeypatch
):
    async with ready(tmp_path, tls, unused_tcp_port_factory(), monkeypatch) as b:
        c, g, j, bench = b.controller, b.session.gateway, b.session.journal, b.rig.bench
        g.charger.timeout = 0.25
        local = await positive_flow(b, "daily")
        published = {**await healthy(c), "running": True, "certificate_remaining_seconds": 86400}
        published["diagnostics"] = snapshot(c, published)
        send, delayed = b.charger.send, None

        # Retain the real reply after the simulated charger answered the exact forwarded Stop.
        async def delay_reply(raw):
            nonlocal delayed
            frame = decode(raw)
            if frame[0] == 3 and any(
                message[1] == frame[1] and message[2] == "RemoteStopTransaction" for message in bench.device_calls
            ):
                delayed = raw
                return
            await send(raw)

        # Refuse only the real query's read of the command binding table.
        def deny_scope(action, first, second, database, trigger):
            return (
                sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and first == "vendor_command_scope"
                else sqlite3.SQLITE_OK
            )

        monkeypatch.setattr(b.charger, "send", delay_reply)
        port = unused_tcp_port_factory()
        api = ManagementServer(ManagementSettings(port, tmp_path / "unused", TOKEN), c, lambda: published)
        await api.start()
        try:
            async with connect(
                f"ws://127.0.0.1:{port}/management",
                additional_headers={"Authorization": "Bearer " + TOKEN},
                subprotocols=["ics-proxy.v1"],
                proxy=None,
            ) as socket:
                initial = (await call(socket, "status"))["result"]
                assert initial["healthy"] and initial["stop_target"]
                reply = await bench.cloud_call(
                    "unanswered-stop", "RemoteStopTransaction", {"transactionId": j.vendor_id(local)}
                )
                assert reply[:3] == [4, "unanswered-stop", "InternalError"] and delayed is not None
                uncertain = (await call(socket, "status"))["result"]
                assert not uncertain["healthy"] and uncertain["operator_reconciliation_required"] is True
                assert "command_outcome_unknown" in uncertain["diagnostics"]["blockers"]

                j.db.set_authorizer(deny_scope)
                try:
                    unreadable = (await call(socket, "status"))["result"]
                finally:
                    j.db.set_authorizer(None)
                for key in (
                    "vendor_write_uncertain",
                    "vendor_reply_storage_pending",
                    "operator_reconciliation_required",
                ):
                    assert unreadable[key] is None
                assert unreadable["state"] == "degraded" and unreadable["control_mode"] == "attention"
                assert unreadable["stop_target"] is None and unreadable["can_pause"]
                for key in (
                    "healthy",
                    "local_healthy",
                    "owner_control_enabled",
                    "can_start",
                    "can_set_current",
                    "can_return",
                ):
                    assert unreadable[key] is False
                for blockers in (unreadable["health_blockers"], unreadable["diagnostics"]["blockers"]):
                    assert "status_unavailable" in blockers and "command_outcome_unknown" not in blockers

                readable = (await call(socket, "status"))["result"]
                assert not readable["healthy"] and readable["operator_reconciliation_required"] is True
                await send(delayed)
                await until(lambda: not g.vendor_write_evidence().unresolved)
                restored = (await call(socket, "status"))["result"]
                assert restored["healthy"] and restored["operator_reconciliation_required"] is False
                assert j.active() == local
                assert sum(frame[2] == "RemoteStopTransaction" for frame in bench.device_calls) == 1
        finally:
            await api.close()


# Intent: missing/wrong/duplicate credentials, browser origins and modified paths cannot reach command dispatch.
# Why: only the same-host authenticated HA client is permitted to request control or inspect private status.
@pytest.mark.parametrize("case", ["missing", "wrong", "duplicate", "origin", "query"])
async def test_management_rejects_unauthorized_handshakes_without_mutation(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    async with managed_bench(tmp_path, tls, unused_tcp_port_factory()) as rig:
        session = managed_session(rig)
        await session.start()
        controller = ManagedController(session)
        port = unused_tcp_port_factory()
        api = ManagementServer(ManagementSettings(port, tmp_path / "unused-secret", TOKEN), controller, lambda: {})
        await api.start()
        before = session.journal.get("control")
        headers = [] if case == "missing" else [("Authorization", "Bearer " + ("b" * 64 if case == "wrong" else TOKEN))]
        if case == "duplicate":
            headers.append(("Authorization", "Bearer " + TOKEN))
        path = "/management?command=pause" if case == "query" else "/management"
        try:
            with pytest.raises(InvalidStatus) as refusal:
                async with connect(
                    f"ws://127.0.0.1:{port}{path}",
                    additional_headers=headers,
                    origin="http://untrusted.invalid" if case == "origin" else None,
                    subprotocols=["ics-proxy.v1"],
                ):
                    pass
            assert refusal.value.response.status_code == HTTPStatus.UNAUTHORIZED
            assert session.journal.get("control") == before
            assert session.journal.db.execute("SELECT COUNT(*) FROM managed_requests").fetchone()[0] == 0
            assert rig.bench.device_calls == []
        finally:
            await api.close()


# Intent: arbitrary RPC, Start, extra arguments and bad revisions are refused without changing durable intent.
# Why: authentication grants only the narrow management operations, not unrestricted charger administration.
@pytest.mark.parametrize(
    "payload",
    [
        {"command": "start"},
        {"command": "Reset"},
        {"command": "pause", "revision": True},
        {"command": "pause", "revision": -1},
        {"command": "pause", "revision": 0, "extra": 1},
        {"command": "app_control", "revision": "0"},
    ],
)
async def test_management_validation_precedes_durable_mutation(
    tmp_path: Path,
    tls: tuple[ssl.SSLContext, ssl.SSLContext, Path],
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    payload: dict[str, Any],
) -> None:
    async with managed_bench(tmp_path, tls, unused_tcp_port) as rig:
        session = managed_session(rig)
        await session.start()
        controller = ManagedController(session)
        api = ManagementServer(ManagementSettings(19001, tmp_path / "unused", TOKEN), controller, lambda: {})
        from ics_proxy_core.engine.security import SecurityError

        with pytest.raises(SecurityError):
            await api.dispatch(json.dumps({"id": uuid.uuid4().hex, **payload}))
        assert controller.requests.intent().mode == "app"
        assert session.journal.db.execute("SELECT COUNT(*) FROM managed_requests").fetchone()[0] == 0
