# Modified for the standalone iCS proxy repository.
"""Expiry, immutable lifecycle replies and nested authorization against the actual gateway."""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from ics_proxy_core.engine import rpc
from ics_proxy_core.engine.auth_info import DENIAL_FLOOR, InfoBook, tag_key, validate_info
from ics_proxy_core.engine.gateway import decode
from ics_proxy_core.engine.policy import DeniedError, Policy
from ics_proxy_core.engine.rpc import RegistrationDeferredError, UnavailableError
from ics_proxy_core.engine.store import Journal, RecoveryRequiredError
from ics_proxy_core.frames import build_call, build_call_error, build_call_result
from tests.prototype_rig import START, Rig
from tests.trial_peer import info


# Intent: Check the handling of non-ASCII tags and their ASCII lookalikes.
# Why: A lookalike must not acquire local authority or inherit a cached approval.
def test_local_tags_and_cached_authority_use_the_ascii_identity_boundary() -> None:
    policy = Policy(allowed_tags=frozenset({"TESTK"}))
    assert policy.is_local_tag("testk")
    assert tag_key("TESTK") == tag_key("testk")
    # A non-ASCII spelling stays a separate identity even when Unicode folds it into ASCII.
    assert not policy.is_local_tag("TESTK")
    assert tag_key("TESTK") != tag_key("TESTK")


class StrictRig(Rig):
    """Independent peers can ask nested questions before acknowledging a RemoteStart."""

    # Keep all gateway/journal behavior real while controlling only the synthetic cloud's actual replies.
    def __init__(self, path: Path) -> None:
        super().__init__(path, Policy(strict_cloud_authorization=True, trust_vendor_start_tags=True))
        self.actual_info = info()
        self.start_info: dict[str, Any] | None = None
        self.nested = False
        self.nested_replies: dict[str, asyncio.Future[list[Any]]] = {}
        self.authorization_seen = asyncio.Event()
        self.authorization_release: asyncio.Event | None = None
        self.authorization_failure: str | None = None
        self.boot_status = "Accepted"

    # Return correlated metadata, retaining ordinary Boot and lifecycle behavior from the independent peer.
    async def vendor_send(self, raw: str) -> None:
        frame = decode(raw)
        if frame[0] == 2 and frame[2] == "Authorize":
            self.vendor_frames.append(frame)
            self.authorization_seen.set()
            if self.authorization_release is not None:
                await self.authorization_release.wait()
            if self.authorization_failure == "timeout":
                return
            if self.authorization_failure == "callerror":
                await self.gateway.receive("vendor", build_call_error(frame[1], "InternalError", "synthetic refusal"))
                return
            await self.gateway.receive("vendor", build_call_result(frame[1], {"idTagInfo": self.actual_info}))
        elif frame[0] == 2 and frame[2] == "BootNotification" and self.boot_status != "Accepted":
            self.vendor_frames.append(frame)
            await self.gateway.receive(
                "vendor",
                build_call_result(
                    frame[1], {"status": self.boot_status, "interval": 30, "currentTime": "2030-01-01T00:00:00Z"}
                ),
            )
        elif frame[0] == 2 and frame[2] == "StartTransaction" and self.start_info is not None:
            self.vendor_frames.append(frame)
            self.next_vendor += 1
            await self.gateway.receive(
                "vendor", build_call_result(frame[1], {"transactionId": self.next_vendor, "idTagInfo": self.start_info})
            )
        else:
            await super().vendor_send(raw)

    # Force the difficult ordering: nested Authorize and Start both arrive before RemoteStart's result.
    async def charger_send(self, raw: str) -> None:
        frame = decode(raw)
        if frame[0] != 2 and frame[1] in self.nested_replies:
            self.charger_frames.append(frame)
            self.nested_replies[frame[1]].set_result(frame)
            return
        if frame[0] == 2 and frame[2] == "RemoteStartTransaction" and self.nested:
            self.charger_frames.append(frame)
            for token, action, payload in (
                ("nested-auth", "Authorize", {"idTag": frame[3]["idTag"]}),
                ("nested-start", "StartTransaction", {**START, "idTag": frame[3]["idTag"]}),
            ):
                future: asyncio.Future[list[Any]] = asyncio.get_running_loop().create_future()
                self.nested_replies[token] = future
                await self.gateway.receive("charger", build_call(token, action, payload))
                answer = await asyncio.wait_for(future, 0.3)
                assert answer[0] == 3 and answer[2]["idTagInfo"] == self.actual_info
            await self.gateway.receive("charger", build_call_result(frame[1], {"status": "Accepted"}))
        else:
            await super().charger_send(raw)


# Intent: actual cloud metadata is available before a nested charger authorization, without a gate cycle.
# Why: waiting for the cloud from inside the charger gate can deadlock RemoteStart against its own Authorize.
async def test_preflight_authorization_before_nested_start(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    await rig.boot()
    await rig.cloud()
    rig.nested = True
    result = await rig.vendor("remote", "RemoteStartTransaction", {"connectorId": 1, "idTag": "DYNAMIC"})
    assert result[2]["status"] == "Accepted"
    assert rig.store.active() == 1001
    assert len([f for f in rig.vendor_frames if f[0] == 2 and f[2] == "Authorize"]) == 1
    assert not rig.gateway.failures
    await rig.close()


# Intent: expiry/revocation changes new permission but never rewrites the original accepted lifecycle reply.
# Why: retransmitted facts must retain their exact local id, parent metadata and initial expiry across restart.
async def test_original_start_metadata_survives_expiry_restart_and_retries(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    rig = StrictRig(path)
    await rig.boot()
    await rig.cloud()
    authorized = await rig.charger("auth", "Authorize", {"idTag": "local_test"})
    assert authorized[2] == {"idTagInfo": rig.actual_info}
    first = await rig.charger("start", "StartTransaction", START)
    expected = first[2]
    rig.gateway.auth_info.put("LOCAL_TEST", info(status="Blocked"))
    assert (await rig.charger("retry-new-id", "StartTransaction", START))[2] == expected
    await rig.close()
    rig = StrictRig(path)
    assert (await rig.charger("restart-retry", "StartTransaction", START))[2] == expected
    assert (await rig.charger("blocked-auth", "Authorize", {"idTag": "LOCAL_TEST"}))[2]["idTagInfo"][
        "status"
    ] == "Blocked"
    rig.gateway.auth_info.put("LOCAL_TEST", info(expiryDate=(datetime.now(UTC) - timedelta(seconds=1)).isoformat()))
    assert (await rig.charger("expired-auth", "Authorize", {"idTag": "LOCAL_TEST"}))[2]["idTagInfo"][
        "status"
    ] == "Expired"
    assert (await rig.charger("still-original", "StartTransaction", START))[2] == expected
    await rig.close()


# Intent: binding to an active session cannot override cloud expiry, and parent metadata grants no sibling permission.
# Why: a single-start grant must not become an indefinite tag/group allowlist.
async def test_bound_grant_expiry_parent_and_case_rules(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    rig.gateway.auth_info.put("Dynamic", rig.actual_info)
    rig.gateway.authorisation.reserve("Dynamic")
    answer = await rig.charger("start", "StartTransaction", {**START, "idTag": "dynamic"})
    assert answer[2]["transactionId"] == 1001
    assert rig.gateway.authorisation.allows("DYNAMIC")
    assert (await rig.charger("sibling", "Authorize", {"idTag": "PARENT"}))[2] == {"idTagInfo": {"status": "Invalid"}}
    rig.gateway.auth_info.put("DYNAMIC", info(expiryDate=(datetime.now(UTC) - timedelta(seconds=1)).isoformat()))
    assert (await rig.charger("expired", "Authorize", {"idTag": "dynamic"}))[2]["idTagInfo"]["status"] == "Expired"
    await rig.close()


# Intent: a missing expiry is not invented; narrow dynamic trials reject it before forwarding a start.
# Why: an unbounded device-side authorization cache would outlive the proxy's bounded pending grant.
async def test_dynamic_start_requires_actual_future_expiry(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    rig.actual_info = {"status": "Accepted"}
    await rig.boot()
    await rig.cloud()
    answer = await rig.vendor("remote", "RemoteStartTransaction", {"connectorId": 1, "idTag": "DYNAMIC"})
    assert answer[0] == 4
    assert not any(f[0] == 2 and f[2] == "RemoteStartTransaction" for f in rig.charger_frames)
    assert not rig.store.get("vendor_start_grant")
    await rig.close()


# Intent: local stop wins while upstream authorization is in progress.
# Why: an earlier cloud permission cannot release the hold after the stop has changed local authority.
async def test_stop_during_upstream_authorization(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    await rig.boot()
    await rig.cloud()
    rig.authorization_release = asyncio.Event()
    remote = asyncio.create_task(rig.vendor("remote", "RemoteStartTransaction", {"connectorId": 1, "idTag": "DYNAMIC"}))
    await rig.authorization_seen.wait()
    await rig.gateway.stop()
    rig.authorization_release.set()
    assert (await remote)[0] == 4
    assert rig.firmware.effective_limit() == 0 and rig.store.get("control")["inhibit"]
    assert not any(f[0] == 2 and f[2] == "RemoteStartTransaction" for f in rig.charger_frames)
    await rig.close()


# Intent: Stop without a tag cannot update an arbitrary starting tag from optional upstream metadata.
# Why: a cloud Stop reply does not identify whose authorization cache entry it describes in that case.
async def test_stop_without_tag_does_not_guess_cache_subject(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    rig.gateway.auth_info.put("LOCAL_TEST", rig.actual_info)
    await rig.boot()
    await rig.charger("start", "StartTransaction", START)
    await rig.cloud()
    before = rig.gateway.auth_info.get("LOCAL_TEST")
    rig.vendor_result = {"idTagInfo": info(status="Blocked")}
    payload = {"transactionId": 1001, "timestamp": START["timestamp"], "meterStop": 1000}
    assert (await rig.charger("stop", "StopTransaction", payload))[2] == {}
    await rig.gateway.flush()
    assert rig.gateway.auth_info.get("LOCAL_TEST") == before
    assert (await rig.charger("retry-stop", "StopTransaction", payload))[2] == {}
    await rig.close()


# Intent: a late actual cloud rejection retains the history fact and installs a physical zero hold.
# Why: a locally accepted offline session cannot be silently relabelled Accepted by a negative cloud response.
async def test_late_cloud_rejection_holds_zero_and_retains_original_receipt(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    await rig.boot()
    original = (await rig.charger("start", "StartTransaction", START))[2]
    rig.start_info = info(status="Blocked")
    with pytest.raises(RecoveryRequiredError):
        await rig.cloud()
    assert rig.firmware.effective_limit() == 0 and rig.store.get("control")["inhibit"]
    assert rig.store.next_delivery() is None
    assert rig.store.vendor_id(original["transactionId"]) == 9001
    assert (await rig.charger("retry", "StartTransaction", START))[2] == original
    await rig.close()


# Intent: a late Start denial wins over an earlier Authorize approval on the same cloud connection.
# Why: the approval handler can resume after the later reply, even though its frame arrived first.
@pytest.mark.parametrize("settle_denial_first", [False, True])
async def test_authorize_approval_keeps_its_original_reply_order(tmp_path: Path, settle_denial_first: bool) -> None:
    rig = StrictRig(tmp_path / "state.db")
    gateway, journal = rig.gateway, rig.store
    await rig.boot()
    local = (await rig.charger("start", "StartTransaction", START))[2]["transactionId"]
    start_wires = []
    tag = START["idTag"]

    # Answer both actual calls under their own IDs, with the first sender still unwinding.
    async def cloud_send(raw: str) -> None:
        frame = decode(raw)
        if frame[0] == 2 and frame[2] == "StartTransaction":
            start_wires.append(frame[1])
        elif frame[0] == 2 and frame[2] == "Authorize":
            await rig.vendor_send(raw)
            await gateway.receive(
                "vendor",
                build_call_result(start_wires[0], {"transactionId": 9001, "idTagInfo": info(status="Blocked")}),
            )
            if settle_denial_first:
                with pytest.raises(RecoveryRequiredError, match="cloud denied"):
                    await gateway.flush()
        else:
            await rig.vendor_send(raw)

    gateway.attach_vendor(cloud_send)
    try:
        with pytest.raises(RecoveryRequiredError, match="awaiting its original reply"):
            await gateway.flush(can_send=lambda: True)
        approval = await gateway._cloud_authorize(tag)
        if settle_denial_first:
            assert approval["status"] == "Blocked"
        else:
            with pytest.raises(RecoveryRequiredError, match="cloud denied"):
                await gateway.flush()
        assert gateway.auth_info.stored(tag)["status"] == "Blocked"
        assert journal.vendor_id(local) == 9001 and len(start_wires) == 1
        assert journal.next_delivery() is None
    finally:
        await rig.close()


# Intent: protected revocations cannot be evicted into a local fallback permission when the book is full.
# Why: bounded storage must fail closed rather than silently forget the current owner's denied tag.
async def test_metadata_capacity_protects_configured_revocations(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    book = InfoBook(rig.store, capacity=1, protected_tags=frozenset({"LOCAL_TEST"}))
    book.put("LOCAL_TEST", info(status="Blocked"))
    with pytest.raises(RecoveryRequiredError):
        book.put("OTHER", info())
    assert book.get("local_test")["status"] == "Blocked"
    await rig.close()


# Intent: a current dynamic revocation survives eviction while an older unrelated decision can leave the bounded book.
# Why: protecting only configured owner tags would silently forget the current app grant's denial under cache pressure.
def test_metadata_capacity_protects_current_dynamic_grant(tmp_path: Path) -> None:
    journal = Journal(tmp_path / "state.db", "OFFLINE001")
    try:
        book = InfoBook(journal, capacity=2)
        blocked = info(status="Blocked")
        assert book.put("CURRENT", blocked) == blocked
        journal.put("vendor_start_grant", {"digest": tag_key("current")})
        book.put("OLD", info())
        book.put("NEW", info())
        assert book.get("CURRENT") == blocked
        assert book.get("OLD") is None
        assert book.get("NEW")["status"] == "Accepted"
    finally:
        journal.close()


# Intent: retain the ordering of a refused tag when capacity evicts its exact record.
# Why: a rollback must retain the refusal, and a committed eviction must keep older approvals ineligible.
@pytest.mark.parametrize("source", ["cache", "checkpoint", "legacy"])
def test_evicted_refusal_keeps_its_order_atomically(tmp_path: Path, source: str) -> None:
    path = tmp_path / "state.db"
    protected = frozenset({"LOCAL_TEST"})
    journal = Journal(path, "OFFLINE001")
    book = InfoBook(journal, capacity=3, protected_tags=protected)
    approved, refused = info(), info(status="Blocked")
    older = None if source == "legacy" else book.observe()
    try:
        book.put("LOCAL_TEST", approved)
        book.put("CURRENT", refused)
        journal.put("vendor_start_grant", {"digest": tag_key("CURRENT")})
        if source == "legacy":
            with journal.atomic():
                book.put_delivery("HISTORICAL", refused, None, restored=True)
        elif source == "checkpoint":
            journal.db.execute(
                "CREATE TEMP TRIGGER refuse_auth_cache BEFORE INSERT ON auth_info "
                "BEGIN SELECT RAISE(ABORT,'synthetic authorization cache refusal'); END"
            )
            assert book.deny("HISTORICAL", refused) == refused
            journal.db.execute("DROP TRIGGER refuse_auth_cache")
        else:
            book.put("HISTORICAL", refused)

        fresh = book.observe()
        with pytest.raises(RuntimeError, match="synthetic rollback"), journal.atomic():
            book.put_delivery("NEW", approved, fresh, restored=False)
            assert journal.get(DENIAL_FLOOR)["sequence"] < fresh.sequence
            raise RuntimeError("synthetic rollback")
        assert journal.get(DENIAL_FLOOR) is None
        assert book.stored("HISTORICAL") == refused
        assert book.put("NEW", approved, fresh) == approved
        assert book.stored("HISTORICAL") is None
        assert book.stored("LOCAL_TEST") == approved
        assert book.stored("CURRENT") == refused
        with journal.atomic():
            book.put_delivery("HISTORICAL", approved, older, restored=True)
        assert book.stored("HISTORICAL") is None
    finally:
        journal.close()

    journal = Journal(path, "OFFLINE001")
    try:
        book = InfoBook(journal, capacity=3, protected_tags=protected)
        with journal.atomic():
            book.put_delivery("HISTORICAL", approved, older, restored=True)
        assert book.stored("HISTORICAL") is None
        assert book.stored("NEW") == approved
        assert book.stored("LOCAL_TEST") == approved
        assert book.stored("CURRENT") == refused
        assert book.put("HISTORICAL", approved) == approved
    finally:
        journal.close()


# Intent: an accumulation of interrupted lookups cannot block new vendor tags or restore stale approval.
# Why: replacing an old marker needs durable ordering evidence while configured tags keep their own decisions.
def test_interrupted_authorization_capacity_preserves_older_denial_risk(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    protected = frozenset({"LOCAL_TEST"})
    journal = Journal(path, "OFFLINE001")
    try:
        book = InfoBook(journal, capacity=2, protected_tags=protected)
        cached = info()
        book.put("LOCAL_TEST", cached)
        book.put("OLDER", cached)
        book.begin_query("OLDER")
        book.begin_query("UNANSWERED")
        query, first = book.begin_query("NEW")
        assert first
        assert book.stored("LOCAL_TEST") == cached
        assert book.stored("OLDER") is None
        assert book.put("NEW", cached, query_sequence=query) == cached
    finally:
        journal.close()

    journal = Journal(path, "OFFLINE001")
    try:
        book = InfoBook(journal, capacity=2, protected_tags=protected)
        assert book.stored("LOCAL_TEST") == cached
        assert not book.permits_local_fallback("OLDER")
        assert book.stored("NEW") == cached
    finally:
        journal.close()


# Intent: failed denial saves consume bounded memory and work while retaining exact configured-owner refusals.
# Why: after storage recovers, replacing the process must still respect the discarded denial's order.
def test_pending_denial_backlog_is_bounded_and_keeps_its_order(tmp_path: Path, monkeypatch) -> None:
    path = tmp_path / "state.db"
    journal = Journal(path, "OFFLINE001")
    protected = frozenset({"LOCAL_TEST"})
    blocked = info(status="Blocked")
    try:
        book = InfoBook(journal, capacity=4, protected_tags=protected)
        book.put("LOCAL_TEST", info())
        older_refusal = book.observe()
        approval = book.observe()
        book.put("DYNAMIC", info(), approval)
        journal.put("vendor_start_grant", {"digest": tag_key("DYNAMIC")})
        attempts = 0

        # Simulate a journal connection whose write transactions temporarily cannot start.
        def unavailable():
            nonlocal attempts
            attempts += 1
            raise sqlite3.OperationalError("synthetic storage unavailable")

        with monkeypatch.context() as storage:
            storage.setattr(journal, "atomic", unavailable)
            for tag in ("LOCAL_TEST", "DYNAMIC", *(f"OTHER_{i}" for i in range(12))):
                before = attempts
                assert book.deny(tag, blocked) == blocked
                assert attempts - before <= 2
                assert len(book._pending_denials) <= 5
            assert book.stored("LOCAL_TEST") == blocked
            assert book.stored("DYNAMIC") is None
            before = attempts
            book.retry_denials()
            assert attempts - before <= 2

        for _ in range(3):
            book.retry_denials()
        assert not book._pending_denials
        assert journal.get(DENIAL_FLOOR)["sequence"] > approval.sequence
    finally:
        journal.close()

    journal = Journal(path, "OFFLINE001")
    try:
        book = InfoBook(journal, capacity=4, protected_tags=protected | {"DYNAMIC"})
        assert book.stored("LOCAL_TEST") == blocked
        assert book.stored("DYNAMIC") is None
        assert not book.permits_local_fallback("DYNAMIC")
        with journal.atomic():
            book.put_delivery("DYNAMIC", blocked, older_refusal, restored=True)
        saved = journal.db.execute("SELECT sequence FROM auth_info_order WHERE digest=?", (tag_key("DYNAMIC"),))
        assert saved.fetchone()["sequence"] == approval.sequence
        with pytest.raises(RecoveryRequiredError, match="requires a fresh decision"):
            book.put("DYNAMIC", info(), approval)
        assert book.put("DYNAMIC", info())["status"] == "Accepted"
    finally:
        journal.close()


# Intent: an explicitly approved owner can authorize without cloud, with only a fresh bounded local permission.
# Why: local control must remain usable offline without inventing cloud metadata or an indefinite cached grant.
async def test_local_owner_offline_authorization_has_bounded_local_expiry(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    try:
        await rig.boot()
        before = datetime.now(UTC)
        answer = await rig.charger("local-auth", "Authorize", {"idTag": "local_test"})
        metadata = answer[2]["idTagInfo"]
        assert set(metadata) == {"status", "expiryDate"}
        assert metadata["status"] == "Accepted"
        expiry_at = datetime.fromisoformat(metadata["expiryDate"])
        assert before + timedelta(seconds=59) <= expiry_at <= datetime.now(UTC) + timedelta(seconds=60)
        assert not rig.vendor_frames
    finally:
        await rig.close()


# Intent: a connected but unregistered cloud uses the same bounded local/cache permission as a disconnected cloud.
# Why: Pending/Rejected registration cannot turn an approved local tag into an OCPP InternalError or hide revocation.
@pytest.mark.parametrize("registration", ["connected", "Pending", "Rejected"])
@pytest.mark.parametrize("decision", ["local", "cached", "blocked", "expired", "unknown"])
async def test_authorize_before_cloud_registration_keeps_local_permission(
    tmp_path: Path, registration: str, decision: str
) -> None:
    rig = StrictRig(tmp_path / "state.db")
    try:
        await rig.boot()
        tag = "UNAPPROVED" if decision == "unknown" else "local_test"
        cached = None
        if decision != "local":
            cached = info(
                status="Blocked" if decision == "blocked" else "Accepted",
                **({"expiryDate": "2000-01-01T00:00:00Z"} if decision == "expired" else {}),
            )
            rig.gateway.auth_info.put(tag, cached)
        rig.boot_status = "Pending" if registration == "connected" else registration
        rig.gateway.attach_vendor(rig.vendor_send)
        if registration != "connected":
            with pytest.raises(RegistrationDeferredError):
                await rig.gateway._ensure_vendor_boot()
        assert rig.gateway.vendor_registration == registration
        before = datetime.now(UTC)
        answer = await rig.charger("local-auth", "Authorize", {"idTag": tag})
        assert answer[:2] == [3, "local-auth"]
        metadata = answer[2]["idTagInfo"]
        if decision == "local":
            assert set(metadata) == {"status", "expiryDate"}
            assert metadata["status"] == "Accepted"
            expiry_at = datetime.fromisoformat(metadata["expiryDate"])
            assert before + timedelta(seconds=59) <= expiry_at <= datetime.now(UTC) + timedelta(seconds=60)
        elif decision == "unknown":
            assert metadata == {"status": "Invalid"}
        else:
            assert cached is not None
            assert metadata == {**cached, "status": "Expired" if decision == "expired" else cached["status"]}
        assert not [frame for frame in rig.vendor_frames if frame[0] == 2 and frame[2] == "Authorize"]
    finally:
        await rig.close()


# Intent: ready-cloud refusals and lost replies cannot fall back to an older cached approval.
# Why: once Authorize was dispatched, only its actual reply may grant permission; transport replacement revokes it.
@pytest.mark.parametrize("outcome", ["Blocked", "Expired", "timeout", "callerror", "replaced"])
async def test_registered_cloud_authorize_never_falls_back_after_dispatch(tmp_path: Path, outcome: str) -> None:
    rig = StrictRig(tmp_path / "state.db")
    try:
        await rig.boot()
        await rig.cloud()
        cached = info()
        rig.gateway.auth_info.put("LOCAL_TEST", cached)
        if outcome in ("Blocked", "Expired"):
            rig.actual_info = info(status=outcome)
        elif outcome in ("timeout", "callerror"):
            rig.authorization_failure = outcome
        else:
            rig.authorization_release = asyncio.Event()
        pending = asyncio.create_task(rig.charger("cloud-auth", "Authorize", {"idTag": "LOCAL_TEST"}))
        await rig.authorization_seen.wait()
        if outcome == "replaced":
            rig.gateway.attach_vendor(rig.vendor_send)
            assert rig.authorization_release is not None
            rig.authorization_release.set()
        answer = await pending
        if outcome in ("Blocked", "Expired"):
            assert answer == [3, "cloud-auth", {"idTagInfo": rig.actual_info}]
        else:
            assert answer[:3] == [4, "cloud-auth", "InternalError"]
        assert len([frame for frame in rig.vendor_frames if frame[0] == 2 and frame[2] == "Authorize"]) == 1
    finally:
        if rig.authorization_release is not None:
            rig.authorization_release.set()
        await rig.close()

    if outcome in ("timeout", "callerror"):
        replacement = StrictRig(tmp_path / "state.db")
        try:
            assert replacement.gateway.auth_info.stored("LOCAL_TEST") == cached
        finally:
            await replacement.close()


# Return the exact wire identifier only after the ordinary Authorize caller has timed out.
async def unanswered_authorize(rig: StrictRig, tag: str) -> str:
    rig.authorization_failure = "timeout"
    with pytest.raises(UnavailableError, match="peer outcome is unconfirmed"):
        await rig.gateway._cloud_authorize(tag)
    return next(frame[1] for frame in reversed(rig.vendor_frames) if frame[:1] == [2] and frame[2] == "Authorize")


# Intent: settle overlapping Authorize attempts by reply arrival, including a refusal after caller timeout.
# Why: a later Start depends on the last actual decision for the tag even across a restart.
@pytest.mark.parametrize("approval_first", [False, True])
async def test_late_authorize_refusal_follows_wire_reply_order(tmp_path: Path, approval_first: bool) -> None:
    path = tmp_path / "state.db"
    rig = StrictRig(path)
    tag = START["idTag"]
    approved = info()
    refused = {**info(status="Blocked"), "parentIdTag": "SYNTHETIC_PARENT"}
    try:
        await rig.boot()
        await rig.cloud()
        gateway = rig.gateway
        gateway.use_command_processor()
        gateway.auth_info.put(tag, approved)
        wire = await unanswered_authorize(rig, tag)
        rig.authorization_failure = None
        rig.actual_info = approved
        if approval_first:
            assert await gateway._cloud_authorize(tag) == approved
            assert gateway._local_start_allowed(tag)
        await gateway.receive("vendor", build_call_result(wire, {"idTagInfo": refused}))
        assert gateway.auth_info.stored(tag) == refused
        assert not gateway._local_start_allowed(tag)
        if not approval_first:
            assert await gateway._cloud_authorize(tag) == approved
            assert gateway._local_start_allowed(tag)
    finally:
        await rig.close()

    replacement = StrictRig(path)
    try:
        assert replacement.gateway.auth_info.stored(tag) == (refused if approval_first else approved)
        await replacement.boot()
        result = await replacement.charger("after-late-reply", "StartTransaction", START)
        assert result[0] == (4 if approval_first else 3)
        assert (replacement.store.active() is None) == approval_first
    finally:
        await replacement.close()


# Intent: retire a lookup with no decision when its reply window ends.
# Why: silence must leave earlier permission usable once the exact vendor wire can no longer carry a reply.
@pytest.mark.parametrize("retire", ["expiry", "connection"])
async def test_unanswered_authorize_retires_after_late_window(tmp_path: Path, monkeypatch, retire: str) -> None:
    monkeypatch.setattr(rpc, "LATE_REPLY_SECONDS", 0.04)
    path = tmp_path / "state.db"
    rig = StrictRig(path)
    tag = START["idTag"]
    cached = info()
    try:
        await rig.boot()
        await rig.cloud()
        rig.gateway.auth_info.put(tag, cached)
        wire = await unanswered_authorize(rig, tag)
        assert rig.store.db.execute("SELECT 1 FROM auth_pending_queries").fetchone() is not None
        assert rig.gateway._local_start_allowed(tag)
        if retire == "connection":
            rig.gateway.attach_vendor(rig.vendor_send)
        else:
            await asyncio.sleep(0.08)
        assert rig.store.db.execute("SELECT 1 FROM auth_pending_queries").fetchone() is None
        await rig.gateway.receive("vendor", build_call_result(wire, {"idTagInfo": info(status="Blocked")}))
        assert rig.gateway.auth_info.stored(tag) == cached
    finally:
        await rig.close()

    replacement = StrictRig(path)
    try:
        assert replacement.gateway.auth_info.stored(tag) == cached
    finally:
        await replacement.close()


# Intent: preserve a retained StartTransaction receipt when an Authorize lookup competes for the last slot.
# Why: the actual Start acknowledgement is still needed to settle its durable transaction.
async def test_authorize_window_pressure_preserves_the_late_start_receipt(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(rpc, "LATE_REPLY_CAPACITY", 1)
    rig = StrictRig(tmp_path / "state.db")
    try:
        await rig.boot()
        await rig.cloud()
        local = (await rig.charger("start", "StartTransaction", START))[2]["transactionId"]
        rig.drop_cloud_start = True
        with pytest.raises(RecoveryRequiredError, match="awaiting its original reply"):
            await rig.gateway.flush(can_send=lambda: True)
        wire = next(frame[1] for frame in rig.vendor_frames if frame[:1] == [2] and frame[2] == "StartTransaction")
        await unanswered_authorize(rig, START["idTag"])
        assert rig.store.db.execute("SELECT 1 FROM auth_pending_queries").fetchone() is None
        await rig.gateway.receive("vendor", build_call_result(wire, {"transactionId": 9001, "idTagInfo": info()}))
        await rig.gateway.flush()
        assert rig.store.vendor_id(local) == 9001
    finally:
        await rig.close()


# Intent: retain exact uncertainty when the proxy exits after timeout or cannot write a late refusal.
# Why: reopening committed state must require fresh evidence before it can use an older approval.
@pytest.mark.parametrize("reply", ["pending", "write-failure"])
async def test_late_authorize_marker_survives_interrupted_process(tmp_path: Path, reply: str) -> None:
    rig = StrictRig(tmp_path / "state.db")
    snapshot = tmp_path / "interrupted.db"
    tag = START["idTag"]
    try:
        await rig.boot()
        await rig.cloud()
        gateway = rig.gateway
        gateway.use_command_processor()
        gateway.auth_info.put(tag, info())
        wire = await unanswered_authorize(rig, tag)
        rig.authorization_failure = None
        assert await gateway._cloud_authorize(tag) == rig.actual_info
        # The second decision settles its own attempt while the first exact reply can still arrive.
        assert rig.store.db.execute("SELECT COUNT(*) FROM auth_pending_queries").fetchone()[0] == 1
        if reply == "write-failure":
            rig.store.db.execute(
                "CREATE TEMP TRIGGER refuse_denial_receipt BEFORE INSERT ON auth_denial_replies "
                "BEGIN SELECT RAISE(ABORT,'synthetic authorization receipt refusal'); END"
            )
            await gateway.receive("vendor", build_call_result(wire, {"idTagInfo": info(status="Blocked")}))
            assert gateway.auth_info.stored(tag)["status"] == "Blocked"
            assert not gateway._local_start_allowed(tag)
        else:
            assert await unanswered_authorize(rig, tag) != wire
            assert rig.store.db.execute("SELECT COUNT(*) FROM auth_pending_queries").fetchone()[0] == 2

        # Reopen the same committed SQLite state that an abrupt exit would leave behind.
        copied = sqlite3.connect(snapshot)
        try:
            rig.store.db.backup(copied)
        finally:
            copied.close()
    finally:
        await rig.close()

    replacement = StrictRig(snapshot)
    try:
        gateway = replacement.gateway
        assert replacement.store.db.execute("SELECT COUNT(*) FROM auth_pending_queries").fetchone()[0] == 1
        assert gateway.auth_info.stored(tag) is None
        assert not gateway._local_start_allowed(tag)
        assert gateway.local_start_needs_renewal(tag)
        await replacement.boot()
        await replacement.cloud()
        assert await gateway._cloud_authorize(tag) == replacement.actual_info
        assert gateway._local_start_allowed(tag)
    finally:
        await replacement.close()


# Intent: retain uncertainty when an actual already-expired approval cannot be saved.
# Why: an older approval with a future expiry must stay unusable on restart until the tag is renewed.
async def test_valid_expired_authorize_survives_failed_save_as_uncertain(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    rig = StrictRig(path)
    tag = START["idTag"]
    try:
        await rig.boot()
        await rig.cloud()
        rig.gateway.auth_info.put(tag, info())
        rig.actual_info = info(expiryDate="2020-01-01T00:00:00Z")
        rig.store.db.execute(
            "CREATE TEMP TRIGGER refuse_auth_cache BEFORE INSERT ON auth_info "
            "BEGIN SELECT RAISE(ABORT,'synthetic authorization cache refusal'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="synthetic authorization cache refusal"):
            await rig.gateway._cloud_authorize(tag)
    finally:
        await rig.close()

    replacement = StrictRig(path)
    try:
        assert replacement.gateway.auth_info.stored(tag) is None
        assert not replacement.gateway._local_start_allowed(tag)
    finally:
        await replacement.close()


# Intent: a real cloud denial remains current after a refused cache save, cancellation and process replacement.
# Why: the old approval must never be usable for a new Start once the cloud has refused that tag.
@pytest.mark.parametrize(
    "exit_kind", ["completed", "cancelled", "checkpoint-refused", "restart-before-save", "retry-before-restart"]
)
async def test_cloud_denial_survives_storage_refusal_and_sender_exit(tmp_path: Path, exit_kind: str) -> None:
    path = tmp_path / "state.db"
    rig = StrictRig(path)
    draining = asyncio.Event()
    release = asyncio.Event()
    caller = None
    refused = info(status="Blocked")
    try:
        await rig.boot()
        await rig.cloud()
        tag = "LOCAL_TEST"
        rig.gateway.auth_info.put(tag, info())
        rig.gateway.auth_info.put("OTHER_TAG", info())
        rig.actual_info = refused
        rig.store.db.execute(
            "CREATE TEMP TRIGGER refuse_auth_cache BEFORE INSERT ON auth_info "
            "BEGIN SELECT RAISE(ABORT,'synthetic authorization cache refusal'); END"
        )
        needs_fresh_reply = exit_kind in ("restart-before-save", "retry-before-restart")
        if exit_kind == "checkpoint-refused" or needs_fresh_reply:
            rig.store.db.execute(
                "CREATE TEMP TRIGGER refuse_denial_receipt BEFORE INSERT ON auth_denial_replies "
                "BEGIN SELECT RAISE(ABORT,'synthetic authorization receipt refusal'); END"
            )
        if exit_kind == "cancelled":
            # The cloud delivers its real reply while the sender is still completing transport work.
            async def drain(raw: str) -> None:
                await rig.vendor_send(raw)
                frame = decode(raw)
                if frame[0] == 2 and frame[2] == "Authorize":
                    draining.set()
                    await release.wait()

            rig.gateway.attach_vendor(drain)
            caller = asyncio.create_task(rig.gateway._cloud_authorize(tag))
            await asyncio.wait_for(draining.wait(), 2)
            caller.cancel()
            with pytest.raises(asyncio.CancelledError):
                await caller
        else:
            assert await rig.gateway._cloud_authorize(tag) == rig.actual_info
        assert rig.gateway.auth_info.stored(tag) == rig.actual_info
        assert not rig.gateway._local_start_allowed(tag)
        if exit_kind == "retry-before-restart":
            rig.authorization_failure = "timeout"
            with pytest.raises(UnavailableError):
                await rig.gateway._cloud_authorize(tag)
        if exit_kind == "checkpoint-refused":
            rig.store.db.execute("DROP TRIGGER refuse_denial_receipt")
            rig.gateway.retry_reply_writes()
    finally:
        release.set()
        if caller is not None and not caller.done():
            caller.cancel()
            await asyncio.gather(caller, return_exceptions=True)
        await rig.close()

    replacement = StrictRig(path)
    try:
        g = replacement.gateway
        assert g.auth_info.stored("OTHER_TAG")["status"] == "Accepted"
        assert not g._local_start_allowed(tag)
        if needs_fresh_reply:
            assert g.auth_info.stored(tag) is None
            assert g.local_start_needs_renewal(tag)
            await replacement.boot()
            assert (await replacement.charger("offline-auth", "Authorize", {"idTag": tag}))[2] == {
                "idTagInfo": {"status": "Invalid"}
            }
            await replacement.cloud()
            assert await g._cloud_authorize(tag) == replacement.actual_info
            assert g._local_start_allowed(tag)
        else:
            assert g.auth_info.stored(tag) == refused
    finally:
        await replacement.close()

    if needs_fresh_reply:
        reopened = StrictRig(path)
        try:
            assert reopened.gateway._local_start_allowed(tag)
            assert reopened.gateway.auth_info.permits_local_fallback(tag)
        finally:
            await reopened.close()


# Intent: a failed pre-send journal commit leaves the previous approval intact and sends no request.
# Why: the proxy cannot safely send a lookup whose later refusal it could lose during replacement.
async def test_authorize_requires_a_record_before_sending(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    try:
        await rig.boot()
        await rig.cloud()
        tag = "LOCAL_TEST"
        approved = rig.gateway.auth_info.put(tag, info())
        rig.store.db.execute(
            "CREATE TEMP TRIGGER refuse_auth_lookup BEFORE INSERT ON auth_pending_queries "
            "BEGIN SELECT RAISE(ABORT,'synthetic authorization lookup refusal'); END"
        )
        with pytest.raises(RecoveryRequiredError, match="recorded before sending"):
            await rig.gateway._cloud_authorize(tag)
        assert not rig.authorization_seen.is_set()
        assert rig.gateway.auth_info.stored(tag) == approved
    finally:
        await rig.close()


# Intent: an ordinary Authorize cannot return Accepted after a newer local Stop claimed the station.
# Why: metadata fetched before the hold must not release permission after the awaited cloud reply.
async def test_ordinary_authorize_rechecks_stop_after_cloud_wait(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    await rig.boot()
    await rig.cloud()
    rig.authorization_release = asyncio.Event()
    pending = asyncio.create_task(rig.charger("auth", "Authorize", {"idTag": "LOCAL_TEST"}))
    await rig.authorization_seen.wait()
    await rig.gateway.stop()
    rig.authorization_release.set()
    assert (await pending)[2]["idTagInfo"]["status"] == "Invalid"
    assert rig.firmware.effective_limit() == 0
    await rig.close()


# Intent: a tagged Stop retains its original optional metadata even after cache revocation and a new-id retry.
# Why: late retransmission must not rewrite the reply originally accepted with the completed physical session.
async def test_tagged_stop_metadata_is_an_immutable_fact(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    rig.gateway.auth_info.put("LOCAL_TEST", rig.actual_info)
    await rig.charger("start", "StartTransaction", START)
    payload = {"transactionId": 1001, "timestamp": START["timestamp"], "meterStop": 1000, "idTag": "local_test"}
    first = (await rig.charger("stop", "StopTransaction", payload))[2]
    assert first == {"idTagInfo": rig.actual_info}
    rig.gateway.auth_info.put("LOCAL_TEST", info(status="Blocked"))
    assert (await rig.charger("new-stop-id", "StopTransaction", payload))[2] == first
    await rig.close()


# Intent: a Stop, revocation or expiry during composite readback changes the final Authorize answer.
# Why: the last permission check must follow every await, including physical-ceiling verification.
@pytest.mark.parametrize("change", ["stop", "revoked", "expired"])
@pytest.mark.parametrize("registration", ["Accepted", "Pending"])
async def test_authorize_rechecks_permission_after_cap_readback(tmp_path: Path, change: str, registration: str) -> None:
    from tests.runtime_rig import until

    rig = StrictRig(tmp_path / "state.db")
    await rig.boot()
    if registration == "Accepted":
        await rig.cloud()
    else:
        rig.boot_status = registration
        rig.gateway.attach_vendor(rig.vendor_send)
        with pytest.raises(RegistrationDeferredError):
            await rig.gateway._ensure_vendor_boot()
    seen, release = asyncio.Event(), asyncio.Event()
    normal = rig.charger_send
    paused = False

    # Delay one actual device response after the positive station profile has already been installed.
    async def pause(raw: str) -> None:
        nonlocal paused
        frame = decode(raw)
        if frame[0] == 2 and frame[2] == "GetCompositeSchedule" and not paused:
            paused = True
            seen.set()
            await release.wait()
        await normal(raw)

    rig.gateway.attach_charger(pause)
    pending = asyncio.create_task(rig.charger("auth", "Authorize", {"idTag": "LOCAL_TEST"}))
    await seen.wait()
    stop = None
    if change == "stop":
        stop = asyncio.create_task(rig.gateway.stop())
        await until(lambda: rig.store.get("control", {}).get("inhibit", False))
    elif change == "revoked":
        rig.gateway.auth_info.put("LOCAL_TEST", info(status="Blocked"))
    else:
        rig.gateway.auth_info.put("LOCAL_TEST", info(expiryDate=(datetime.now(UTC) - timedelta(seconds=1)).isoformat()))
    release.set()
    assert (await pending)[2]["idTagInfo"]["status"] != "Accepted"
    if stop is not None:
        await stop
    await rig.close()


# Intent: optional Stop metadata cannot give a dynamic tag an unbounded cache permission.
# Why: the expiry restriction applies to all authorization emissions, even while retiring the grant.
async def test_tagged_dynamic_stop_omits_unbounded_positive_metadata(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    rig.gateway.auth_info.put("DYNAMIC", rig.actual_info)
    rig.gateway.authorisation.reserve("DYNAMIC")
    await rig.charger("start", "StartTransaction", {**START, "idTag": "DYNAMIC"})
    rig.gateway.auth_info.put("DYNAMIC", {"status": "Accepted"})
    payload = {"transactionId": 1001, "timestamp": START["timestamp"], "meterStop": 1000, "idTag": "DYNAMIC"}
    assert (await rig.charger("stop", "StopTransaction", payload))[2] == {}
    assert not rig.gateway.authorisation.allows("DYNAMIC")
    await rig.close()


# Intent: a later actual ACK without expiry cannot widen an already bound dynamic grant into unlimited permission.
# Why: the trial's finite dynamic-tag policy applies on every emission, not only the initial preflight.
async def test_bound_dynamic_grant_cannot_lose_expiry_restriction(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    rig.gateway.auth_info.put("DYNAMIC", rig.actual_info)
    rig.gateway.authorisation.reserve("DYNAMIC")
    await rig.charger("start", "StartTransaction", {**START, "idTag": "DYNAMIC"})
    await rig.boot()
    await rig.cloud()  # The ordinary rig's real synthetic Start ACK contains no expiry metadata.
    assert (await rig.charger("auth", "Authorize", {"idTag": "DYNAMIC"}))[2]["idTagInfo"]["status"] == "Invalid"
    assert not rig.gateway._tag_allowed("DYNAMIC")
    await rig.close()


# Intent: an authorization change before the last send prevents a local RemoteStart.
# Why: local API calls must enforce the same metadata decision as a fresh charger Start/Authorize.
@pytest.mark.parametrize("boundary", ["entry", "readback", "native-send-check"])
async def test_local_start_rechecks_revocation_in_sequence(tmp_path: Path, boundary: str) -> None:
    rig = StrictRig(tmp_path / "state.db")
    if boundary == "entry":
        rig.gateway.auth_info.put("LOCAL_TEST", info(status="Blocked"))
    elif boundary == "readback":
        normal = rig.charger_send

        # Revoke in the independent peer exactly when the station's positive cap has just been installed.
        async def revoke(raw: str) -> None:
            frame = decode(raw)
            if frame[0] == 2 and frame[2] == "GetCompositeSchedule":
                rig.gateway.auth_info.put("LOCAL_TEST", info(status="Blocked"))
            await normal(raw)

        rig.gateway.attach_charger(revoke)
    else:
        await rig.boot()
        await rig.cloud()
        rig.actual_info = info(status="Blocked")

        # An actual cloud refusal arrives while Start awaits its last independent observation.
        async def validate_send(action: str, _payload: dict[str, Any]) -> None:
            if action == "RemoteStartTransaction":
                assert (await rig.gateway._cloud_authorize("LOCAL_TEST"))["status"] == "Blocked"

        rig.gateway.charger.validate_send = validate_send
    with pytest.raises(DeniedError):
        await rig.gateway.start()
    assert not any(frame[0] == 2 and frame[2] == "RemoteStartTransaction" for frame in rig.charger_frames)
    if boundary != "entry":
        assert rig.firmware.effective_limit() == 0
    await rig.close()


# Intent: all unobserved fields and malformed expiry/parent types fail before they become cached authority.
# Why: optional authorization metadata is security-relevant input rather than an opaque successful response.
@pytest.mark.parametrize(
    "value",
    [
        None,
        {},
        {"status": True},
        {"status": "Unknown"},
        {"status": "Accepted", "expiryDate": "2030-01-01"},
        {"status": "Accepted", "parentIdTag": "X" * 21},
        {"status": "Accepted", "parentIdTag": "A\x1fB"},
        {"status": "Accepted", "parentIdTag": "A\x7fB"},
        {"status": "Accepted", "extra": 1},
    ],
)
def test_metadata_validation(value: Any) -> None:
    with pytest.raises(DeniedError):
        validate_info(value)


# Intent: a native timer can send Start directly after yesterday's approval expires.
# Why: renewal must use the live cloud decision and must still lose to a newer local hold.
@pytest.mark.parametrize("outcome", ["Accepted", "Blocked", "pause", "offline"])
async def test_native_direct_start_after_expiry(tmp_path: Path, outcome: str) -> None:
    rig = StrictRig(tmp_path / "state.db")
    await rig.boot()
    if outcome != "offline":
        await rig.cloud()
    rig.gateway.auth_info.put(START["idTag"], info(expiryDate="2000-01-01T00:00:00Z"))
    if outcome == "Blocked":
        rig.actual_info = info(status="Blocked")
    if outcome == "pause":
        rig.authorization_release = asyncio.Event()
    try:
        pending = asyncio.create_task(rig.charger("direct-start", "StartTransaction", START))
        if rig.authorization_release is not None:
            await asyncio.wait_for(rig.authorization_seen.wait(), 1)
            await rig.gateway.stop()
            rig.authorization_release.set()
        result = await pending
        if outcome == "Accepted":
            assert result[0] == 3 and result[2]["idTagInfo"] == rig.actual_info
            assert rig.store.active() == result[2]["transactionId"]
        else:
            assert result[0] == 4 and rig.store.active() is None
        calls = [f for f in rig.vendor_frames if f[0] == 2 and f[2] == "Authorize"]
        assert len(calls) == int(outcome != "offline")
    finally:
        await rig.close()


# Intent: two OCPP requests for the same expired scheduled start share renewal and one immutable transaction.
# Why: the charger retries its timer rapidly when an initial response takes longer than its retry interval.
@pytest.mark.parametrize("outcome", ["accepted", "same_expired", "callerror", "timeout"])
@pytest.mark.parametrize("cached_denial", [False, True])
async def test_overlapping_direct_starts_share_cloud_decision(
    tmp_path: Path, outcome: str, cached_denial: bool
) -> None:
    rig = StrictRig(tmp_path / "state.db")
    try:
        await rig.boot()
        await rig.cloud()
        expired = info(expiryDate="2000-01-01T00:00:00Z")
        rig.gateway.auth_info.put(START["idTag"], info(status="Blocked") if cached_denial else expired)
        if outcome == "same_expired":
            rig.actual_info = expired
        rig.authorization_failure = outcome
        rig.authorization_release = asyncio.Event()
        await rig.gateway.receive("charger", build_call("first", "StartTransaction", START))
        await asyncio.wait_for(rig.authorization_seen.wait(), 1)
        await rig.gateway.receive("charger", build_call("retry", "StartTransaction", START))
        await asyncio.sleep(0)
        rig.authorization_release.set()
        await rig.gateway.drain()
        replies = [f for f in rig.charger_frames if f[1] in ("first", "retry")]
        assert len(replies) == 2
        assert sum(f[0] == 2 and f[2] == "Authorize" for f in rig.vendor_frames) == 1
        if outcome == "accepted":
            assert replies[0][0] == replies[1][0] == 3 and replies[0][2] == replies[1][2]
            assert rig.store.active() == replies[0][2]["transactionId"]
        else:
            assert replies[0][0] == replies[1][0] == 4 and rig.store.active() is None
            rig.actual_info = info()
            rig.authorization_failure = None
            assert (await rig.charger("later", "StartTransaction", START))[0] == 3
            assert sum(f[0] == 2 and f[2] == "Authorize" for f in rig.vendor_frames) == 2
    finally:
        await rig.close()


# Intent: a pending ordinary Authorize can supply the fresh decision needed by a concurrent direct Start.
# Why: the proxy may receive both messages before the initial cloud reply arrives.
async def test_direct_start_uses_concurrent_ordinary_authorize(tmp_path: Path) -> None:
    rig = StrictRig(tmp_path / "state.db")
    try:
        await rig.boot()
        await rig.cloud()
        rig.gateway.auth_info.put(START["idTag"], info(expiryDate="2000-01-01T00:00:00Z"))
        rig.authorization_release = asyncio.Event()
        await rig.gateway.receive("charger", build_call("tag", "Authorize", {"idTag": START["idTag"]}))
        await asyncio.wait_for(rig.authorization_seen.wait(), 1)
        await rig.gateway.receive("charger", build_call("direct", "StartTransaction", START))
        await asyncio.sleep(0)
        rig.authorization_release.set()
        await rig.gateway.drain()
        replies = [f for f in rig.charger_frames if f[1] in ("tag", "direct")]
        assert len(replies) == 2 and all(f[0] == 3 and f[2]["idTagInfo"] == rig.actual_info for f in replies)
        assert rig.store.active() is not None
        assert sum(f[0] == 2 and f[2] == "Authorize" for f in rig.vendor_frames) == 1
    finally:
        await rig.close()


# Intent: an approved timer's cached denial changes only after a fresh correlated cloud decision.
# Why: local policy must neither make a denial permanent nor reverse it without the real backend's permission.
@pytest.mark.parametrize("status", ["Blocked", "Invalid", "Expired", "ConcurrentTx"])
@pytest.mark.parametrize("fresh", ["Accepted", "Blocked"])
async def test_direct_start_refreshes_explicit_denial(tmp_path: Path, status: str, fresh: str) -> None:
    rig = StrictRig(tmp_path / "state.db")
    try:
        await rig.boot()
        await rig.cloud()
        rig.gateway.auth_info.put(START["idTag"], info(status=status))
        rig.actual_info = info(status=fresh)
        result = await rig.charger("direct", "StartTransaction", START)
        assert result[0] == (3 if fresh == "Accepted" else 4)
        assert (rig.store.active() is not None) == (fresh == "Accepted")
        assert sum(f[0] == 2 and f[2] == "Authorize" for f in rig.vendor_frames) == 1
    finally:
        await rig.close()


# Intent: work begun under a retired connection, permission or control ticket cannot accept a direct start.
# Why: a newer owner can release Pause again while the old cloud response is still in flight.
@pytest.mark.parametrize("change", ["pause_return", "replace", "revoke"])
async def test_direct_start_rechecks_authority_during_renewal(tmp_path: Path, change: str) -> None:
    rig = StrictRig(tmp_path / "state.db")
    try:
        await rig.boot()
        await rig.cloud()
        rig.gateway.auth_info.put(START["idTag"], info(expiryDate="2000-01-01T00:00:00Z"))
        rig.authorization_release = asyncio.Event()
        await rig.gateway.receive("charger", build_call("direct", "StartTransaction", START))
        await asyncio.wait_for(rig.authorization_seen.wait(), 1)
        if change == "pause_return":
            await rig.gateway.stop()
            await rig.gateway.release()
        elif change == "replace":
            rig.gateway.attach_charger(rig.charger_send)
        else:
            rig.gateway.auth_info.put(START["idTag"], info(status="Blocked"))
        rig.authorization_release.set()
        await rig.gateway.drain()
        assert not any(f[0] == 3 and f[1] == "direct" for f in rig.charger_frames)
        assert rig.store.active() is None
        assert rig.gateway.auth_info.get(START["idTag"])["status"] == ("Blocked" if change == "revoke" else "Expired")
    finally:
        await rig.close()
