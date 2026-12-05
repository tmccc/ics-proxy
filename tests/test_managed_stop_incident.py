"""The read-only Stop report preserves independent and exactly bound evidence."""

import json
import sqlite3
import uuid
from contextlib import closing
from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest

from ics_proxy_core.engine.command_outcomes import ForwardedReply, OwnerWire, decode_retained_owner_reply
from ics_proxy_core.engine.gateway import Gateway
from ics_proxy_core.engine.managed_intent import ManagedRequests, insert_request
from ics_proxy_core.engine.managed_session_stop import ManagedSessionStop
from ics_proxy_core.engine.stop_settlement import (
    PAUSE_STOP_HISTORY,
    STOP_COMPLETION_FIELDS,
    STOP_SESSION,
    StopPredecessors,
    predecessor_stop_reply,
    settle_saved_stop_rejections,
    stop_receipt_rejected,
)
from ics_proxy_core.engine.store import Journal
from ics_proxy_core.engine.trial_session import save_private
from tools.managed_incident import reference
from tools.managed_stop_incident import STOP_ACTION, stop_incident_report

START = {"connectorId": 1, "meterStart": 100, "timestamp": "2026-11-23T17:30:00Z", "idTag": "private-tag"}
ACCEPTED_AT = 1795455001.0
BOOT = "private-charger-boot"
VENDOR_REQUEST = "vendor-original-call-id"


# Create the receipt independently of any wire or lifecycle evidence.
def write_request(journal, local, *, state="running", **binding):
    token = uuid.uuid4().hex
    insert_request(
        journal,
        token,
        STOP_SESSION,
        2,
        {
            "target": "private-stop-target",
            "accepted_at": ACCEPTED_AT,
            **({"classification": "process_replaced"} if state == "uncertain" else {}),
            "_session_stop": {"local": local, **binding},
        },
        state=state,
    )
    return token


# Bind a vendor mutation to an exact charger call under the normal journal schema.
def vendor_attempt(journal, local, wire, *, result="dispatched"):
    token = journal.mutation_intent("vendor", STOP_ACTION, {"transactionId": 4001})
    journal.bind_vendor_command(
        token, request=VENDOR_REQUEST, vendor_epoch=1, boot=BOOT, wire=wire, local=local, profile=None
    )
    if result != "prepared":
        journal.record_vendor_result(token, result)
    if result in ("Accepted", "Rejected"):
        journal.mutation_finished(token, True)
    return token


# Intent: keep valid lifecycle and sibling Stop evidence when an optional reply cannot be decoded.
# Why: the read-only report can still explain the incident even if one retained checkpoint is unreadable.
@pytest.mark.parametrize("vendor", [False, True], ids=["owner", "vendor"])
@pytest.mark.parametrize("joined", [False, True], ids=["direct", "joined"])
def test_unreadable_stop_checkpoint_preserves_incident_journal(tmp_path, vendor, joined):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("original-start", START)["transactionId"]
        wire = uuid.uuid4().hex
        if vendor:
            token = vendor_attempt(journal, local, wire)
            evidence = ForwardedReply(token, STOP_ACTION, wire, "Accepted")
            damaged = json.dumps(asdict(evidence)).encode().replace(b"Accepted", b"Accepted\xff")
        else:
            token = write_request(journal, local, dispatched=True)
            evidence = OwnerWire(wire, token, token, BOOT, STOP_ACTION, local, None, "Accepted")
            damaged = json.dumps(asdict(evidence)).encode().replace(BOOT.encode(), b"private-boot\xff")
        key = f"retained_stop_{'vendor' if vendor else 'owner'}:{wire}"
        journal.db.execute("INSERT INTO meta VALUES(?,CAST(? AS TEXT))", (key, damaged))

        if joined:
            sibling = write_request(journal, local, dispatched=True)
            journal.outcomes.record_owner_wire(
                OwnerWire(uuid.uuid4().hex, sibling, sibling, BOOT, STOP_ACTION, local, None, "Accepted")
            )
            request = write_request(
                journal,
                local,
                dispatched=False,
                joined=True,
                local_attempts=[sibling] if vendor else [sibling, token],
                vendor_attempts=[token] if vendor else [],
            )
        journal.stop("original-stop", {"transactionId": local, "meterStop": 102, "timestamp": START["timestamp"]})

    if joined:
        report = stop_incident_report(path, events, request_reference=reference(request))
        replies = {attempt["request"]: attempt["reply"] for attempt in report["wire"]["joined_attempts"]}
        assert replies == {reference(sibling): "accepted", reference(token): "missing"}
    else:
        report = (
            stop_incident_report(path, events, vendor=True)
            if vendor
            else stop_incident_report(path, events, request_reference=reference(token))
        )
        assert report["wire"]["dispatch"] == "possible_dispatch"
        assert report["wire"]["reply"] == "missing"
    assert report["journal"]["available"] is True
    assert report["journal"]["lifecycle"] == "closed"

    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT CAST(value AS BLOB) FROM meta WHERE key=?", (key,)).fetchone() == (damaged,)


# Intent: keep the exact Stop request and lifecycle when a historical wire projection is incomplete.
# Why: a missing reply column leaves the command outcome unknown even if closure is still verifiable.
@pytest.mark.parametrize("vendor", [False, True], ids=["owner", "vendor"])
def test_missing_wire_reply_column_preserves_stop_lifecycle(tmp_path, vendor):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("original-start", START)["transactionId"]
        wire = uuid.uuid4().hex
        if vendor:
            token = vendor_attempt(journal, local, wire, result="Accepted")
            journal.db.execute("ALTER TABLE vendor_command_scope RENAME COLUMN wire_result TO old_reply")
        else:
            token = write_request(journal, local, dispatched=True)
            journal.outcomes.record_owner_wire(
                OwnerWire(wire, token, token, BOOT, STOP_ACTION, local, None, "Accepted")
            )
            journal.db.execute("ALTER TABLE owner_command_wires RENAME COLUMN reply TO old_reply")
        journal.stop("original-stop", {"transactionId": local, "meterStop": 102, "timestamp": START["timestamp"]})

    report = stop_incident_report(path, events, vendor=vendor)
    assert report["journal"]["available"]
    assert report["journal"]["request"]["request"] == reference(token)
    assert report["journal"]["lifecycle"] == "closed"
    assert report["journal"]["charger_reported_stop_at"] == "2026-11-23T17:30:00+00:00"
    assert report["wire"]["dispatch"] == ("unknown" if vendor else "possible_dispatch")
    assert report["wire"]["reply"] == "unknown"


# Intent: retain the Stop identity, lifecycle binding and accepted reply when its request state is unreadable.
# Why: each piece of incident evidence can remain useful when another field is damaged.
@pytest.mark.parametrize("vendor", [False, True], ids=["owner", "vendor"])
def test_unreadable_stop_request_state_preserves_other_evidence(tmp_path, vendor):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("original-start", START)["transactionId"]
        wire = uuid.uuid4().hex
        if vendor:
            token = vendor_attempt(journal, local, wire, result="Accepted")
            journal.db.execute("UPDATE mutations SET state=CAST(? AS TEXT) WHERE token=?", (b"\xff", token))
        else:
            token = write_request(journal, local, dispatched=True)
            journal.outcomes.record_owner_wire(
                OwnerWire(wire, token, token, BOOT, STOP_ACTION, local, None, "Accepted")
            )
            journal.db.execute("UPDATE managed_requests SET state=CAST(? AS TEXT) WHERE id=?", (b"\xff", token))
        journal.stop("original-stop", {"transactionId": local, "meterStop": 102, "timestamp": START["timestamp"]})

    report = stop_incident_report(path, events, vendor=vendor, request_reference=None if vendor else reference(token))
    assert report["journal"]["request"]["request"] == reference(token)
    assert report["journal"]["request"]["state"] == "unknown"
    assert report["journal"]["lifecycle"] == "closed"
    assert report["wire"]["reply"] == "accepted"


# Intent: keep a known Stop request when an optional result is unreadable or absent from an older schema.
# Why: its request state does not depend on decoding the optional result fields.
@pytest.mark.parametrize("missing_result", [False, True], ids=["unreadable", "absent"])
def test_stop_incident_keeps_request_without_optional_result(tmp_path, missing_result):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        token = write_request(journal, 42, dispatched=True)
        if missing_result:
            journal.db.execute("ALTER TABLE managed_requests RENAME COLUMN result TO old_result")
        else:
            journal.db.execute("UPDATE managed_requests SET result=CAST(? AS TEXT) WHERE id=?", (b"\xff", token))

    report = stop_incident_report(path, events, request_reference=reference(token))
    assert report["journal"]["available"]
    assert report["journal"]["request"]["request"] == reference(token)
    assert report["journal"]["request"]["state"] == "running"
    assert report["wire"]["reply"] == "unknown"


# Intent: follow only the original predecessor set even if another session has a definite reply.
# Why: a closed follower needs an exact acceptance, or a refusal from every represented predecessor.
@pytest.mark.parametrize(
    ("managed_reply", "vendor_reply", "exact", "unidentified", "expected"),
    [
        ("Rejected", "Accepted", True, False, "Accepted"),
        ("Accepted", "Rejected", True, False, "Accepted"),
        ("Rejected", "Rejected", True, False, "Rejected"),
        ("Rejected", None, True, False, None),
        ("Rejected", "Rejected", True, True, None),
        ("Rejected", "Accepted", False, False, None),
        (None, "Rejected", True, False, None),
    ],
)
def test_bound_stop_predecessor_reply(tmp_path, managed_reply, vendor_reply, exact, unidentified, expected):
    with closing(Journal(tmp_path / "journal.db", "test-charger")) as journal:
        ManagedRequests(journal)
        original = journal.start("original-start", START)["transactionId"]
        journal.stop("original-stop", {"transactionId": original, "meterStop": 102, "timestamp": START["timestamp"]})
        successor = journal.start("new-start", START | {"meterStart": 103})["transactionId"]
        request = write_request(journal, original, dispatched=True)
        journal.outcomes.record_owner_wire(
            OwnerWire(uuid.uuid4().hex, request, request, BOOT, STOP_ACTION, original, None, managed_reply)
        )
        wire = uuid.uuid4().hex
        mutation = vendor_attempt(journal, original if exact else successor, wire)
        if vendor_reply is not None:
            prefix = "retained_stop" if vendor_reply == "Accepted" else "retained_transaction_reply"
            journal.put(f"{prefix}_vendor:{wire}", asdict(ForwardedReply(mutation, STOP_ACTION, wire, vendor_reply)))
        predecessors = StopPredecessors(
            local=original,
            local_requests=(request,),
            vendor_mutations=(mutation,),
            unidentified_shutdown_stop=unidentified,
        )
        assert predecessor_stop_reply(journal.outcomes, original, predecessors) == expected
        if not exact:
            assert predecessor_stop_reply(journal.outcomes, successor, predecessors) is None


# Intent: resolve every combination of definite and missing replies from the three joinable Stop sources.
# Why: every exact refusal is required to fail a joined receipt, while successful settlement needs physical closure.
@pytest.mark.parametrize(
    "local_reply", [None, "Accepted", "Rejected"], ids=["local-missing", "local-accepted", "local-rejected"]
)
@pytest.mark.parametrize(
    "owner_reply", [None, "Accepted", "Rejected"], ids=["pause-missing", "pause-accepted", "pause-rejected"]
)
@pytest.mark.parametrize(
    "vendor_reply", [None, "Accepted", "Rejected"], ids=["vendor-missing", "vendor-accepted", "vendor-rejected"]
)
@pytest.mark.parametrize("unidentified", [False, True], ids=["known-attempts", "unnamed-shutdown"])
@pytest.mark.parametrize("closure", ["open", "report-only", "verified-closure"])
def test_joined_stop_outcomes_and_incident_report_agree(
    tmp_path, local_reply, owner_reply, vendor_reply, unidentified, closure
):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    reported = closure != "open"
    verified = closure == "verified-closure"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("original-start", START)["transactionId"]
        request = write_request(journal, local, dispatched=True)
        pause, ticket, pause_wire, vendor_wire = (uuid.uuid4().hex for _ in range(4))
        insert_request(journal, pause, "pause", 2, {"_stop": {"ticket": ticket, "local": local, "boot": BOOT}})
        journal.outcomes.record_owner_wire(
            OwnerWire(uuid.uuid4().hex, request, request, BOOT, STOP_ACTION, local, None, local_reply)
        )
        journal.outcomes.record_owner_wire(
            OwnerWire(pause_wire, pause, ticket, BOOT, STOP_ACTION, local, None, owner_reply)
        )
        mutation = vendor_attempt(journal, local, vendor_wire)
        if vendor_reply is not None:
            prefix = "retained_stop" if vendor_reply == "Accepted" else "retained_transaction_reply"
            evidence = ForwardedReply(mutation, STOP_ACTION, vendor_wire, vendor_reply)
            journal.put(f"{prefix}_vendor:{vendor_wire}", asdict(evidence))
        joined = write_request(
            journal,
            local,
            dispatched=False,
            joined=True,
            local_attempts=[request],
            owner_wire_attempts=[pause_wire],
            vendor_attempts=[mutation],
            unidentified_shutdown_stop=unidentified,
            closure_verified=verified,
        )
        if reported:
            journal.stop("original-stop", {"transactionId": local, "meterStop": 102, "timestamp": START["timestamp"]})

    all_refused = not unidentified and local_reply == owner_reply == vendor_reply == "Rejected"
    with closing(Journal(path, "test-charger")) as journal:
        requests = ManagedRequests(journal)
        ManagedSessionStop(SimpleNamespace(session=SimpleNamespace(journal=journal, gateway=Gateway(journal))))
        receipt = requests.receipt(joined)
    report = stop_incident_report(path, events, request_reference=reference(joined))
    expected_state = "failed" if all_refused else "completed" if verified else "uncertain"
    assert receipt["state"] == report["journal"]["request"]["state"] == expected_state
    assert (receipt["result"].get("classification") == "stop_rejected") is all_refused
    assert report["journal"]["lifecycle"] == ("closed" if reported else "open")
    assert (report["journal"]["request"]["session_stopped"] is True) is (verified and not all_refused)
    assert report["wire"]["dispatch"] == "joined"
    observed = {attempt["request"]: attempt["reply"] for attempt in report["wire"]["joined_attempts"]}
    expected = {
        reference(token): reply.lower()
        for token, reply in ((request, local_reply), (pause, owner_reply), (mutation, vendor_reply))
        if reply is not None
    }
    assert {token: reply for token, reply in observed.items() if reply in ("accepted", "rejected")} == expected


# Both stored and buffered siblings can keep an exact logical request from settling as rejected.
# Intent: Settle a logical Stop with a rejected wire and a second exact wire outcome.
# Why: A logical Stop must not fail while an exact sibling attempt can still satisfy it.
@pytest.mark.parametrize("sibling_reply", ["Accepted", "Rejected", None])
@pytest.mark.parametrize("buffered", [True, False])
def test_logical_stop_requires_all_exact_wire_rejections(tmp_path, sibling_reply, buffered):
    with closing(Journal(tmp_path / "journal.db", "test-charger")) as journal:
        requests = ManagedRequests(journal)
        local = journal.start("start-token", START)["transactionId"]
        request = write_request(journal, local, dispatched=True)
        follower = write_request(journal, local, joined=1, local_attempts=[request])
        rejected = OwnerWire(uuid.uuid4().hex, request, request, BOOT, STOP_ACTION, local, None, "Rejected")
        sibling = replace(rejected, wire=uuid.uuid4().hex, reply=sibling_reply)
        journal.outcomes.record_owner_wire(rejected)
        if buffered:
            journal.db.execute(
                "CREATE TEMP TRIGGER refuse_stop_wire BEFORE INSERT ON owner_command_wires "
                "BEGIN SELECT RAISE(ABORT, 'fixture refusal'); END"
            )
        journal.outcomes.record_owner_wire(sibling)
        should_reject = sibling_reply == "Rejected"
        assert stop_receipt_rejected(journal, request) is should_reject
        assert stop_receipt_rejected(journal, follower) is should_reject
        predecessors = StopPredecessors(local=local, local_requests=(request,))
        assert predecessor_stop_reply(journal.outcomes, local, predecessors) == sibling_reply
        settle_saved_stop_rejections(journal)
        expected = "failed" if should_reject else "running"
        assert {requests.receipt(identifier)["state"] for identifier in (request, follower)} == {expected}


# Older request-only evidence cannot choose one wire, while exact per-wire evidence retains each reply.
# Intent: Render a Stop incident with request-level evidence from conflicting wires.
# Why: A request reference alone cannot support a definite outcome for one wire.
def test_stop_incident_reports_ambiguous_request_only_fallback(tmp_path):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("start-token", START)["transactionId"]
        request = write_request(journal, local, dispatched=True)
        accepted, rejected = (uuid.uuid4().hex for _ in range(2))
        replies = {
            "additional_accepted_attempts": [{"origin": "local", "identifier": request, "wire": accepted}],
            "rejected_attempts": [{"origin": "local", "identifier": request, "wire": rejected}],
        }
        fallback = write_request(journal, local, state="completed", joined=1, local_attempts=[request], **replies)
        exact = write_request(
            journal, local, state="completed", joined=1, owner_wire_attempts=[accepted, rejected], **replies
        )

    fallback_report = stop_incident_report(path, events, request_reference=reference(fallback))
    assert fallback_report["wire"]["joined_attempts"] == [
        {"origin": "local", "request": reference(request), "reply": "unknown", "reply_source": None}
    ]
    exact_report = stop_incident_report(path, events, request_reference=reference(exact))
    assert [attempt["reply"] for attempt in exact_report["wire"]["joined_attempts"]] == ["accepted", "rejected"]


# Intent: read the legacy scalar accepted predecessor after its original journal row rotates out.
# Why: an older receipt can have an exact retained reply without the newer arrays of bound attempts.
def test_legacy_joined_stop_report_retains_its_primary_reply(tmp_path):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("start-token", START)["transactionId"]
        wire = uuid.uuid4().hex
        vendor = vendor_attempt(journal, local, wire, result="Accepted")
        request = write_request(
            journal, local, joined=1, accepted_attempt={"origin": "vendor", "identifier": vendor, "wire": wire}
        )
        journal.stop("stop-token", {"transactionId": local, "meterStop": 102, "timestamp": START["timestamp"]})
        journal.db.execute(f"UPDATE managed_requests SET {STOP_COMPLETION_FIELDS} WHERE id=?", (request,))
        journal.capacity = 1
        journal.mutation_intent("vendor", "SetChargingProfile", {"profile": "next"})
        assert journal.outcomes.vendor(vendor) is None

    report = stop_incident_report(path, events, request_reference=reference(request))
    assert report["wire"]["joined_attempts"] == [
        {"origin": "vendor", "request": reference(vendor), "reply": "accepted", "reply_source": "joined_receipt"}
    ]


# Intent: keep a rejection recovered from its checkpoint after the original vendor row is rotated.
# Why: history recovery can settle a joined Stop before the checkpoint is promoted to its original wire row.
def test_saved_vendor_rejection_survives_joined_receipt_settlement(tmp_path):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    wire = uuid.uuid4().hex
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("start-token", START)["transactionId"]
        vendor = vendor_attempt(journal, local, wire)
        request = write_request(journal, local, joined=1, vendor_attempts=[vendor])
        checkpoint = f"retained_transaction_reply_vendor:{wire}"
        journal.put(checkpoint, asdict(ForwardedReply(vendor, STOP_ACTION, wire, "Rejected")))
        assert journal.outcomes.vendor(vendor).status is None

        settle_saved_stop_rejections(journal)
        receipt = ManagedRequests(journal).receipt(request)
        assert receipt["state"] == "failed" and receipt["result"]["classification"] == "stop_rejected"
        journal.outcomes.recover_transaction_replies()
        assert journal.outcomes.vendor(vendor).status == "Rejected"
        assert journal.get(checkpoint) is None
        journal.capacity = 1
        journal.mutation_intent("vendor", "SetChargingProfile", {"profile": "next"})
        assert journal.outcomes.vendor(vendor) is None

    report = stop_incident_report(path, events, request_reference=reference(request))
    assert report["wire"]["joined_attempts"] == [
        {"origin": "vendor", "request": reference(vendor), "reply": "rejected", "reply_source": "joined_receipt"}
    ]


# Intent: observe an open session with a missing reply, then record closure for the same session.
# Why: the closure and client receipt should remain separate from the missing reply for both command origins.
@pytest.mark.parametrize("vendor", [False, True], ids=["managed", "vendor-app"])
def test_stop_report_distinguishes_lost_reply_from_later_closed_session(tmp_path, vendor):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    old_run, next_run, call = (uuid.uuid4().hex for _ in range(3))
    events.write_text(
        "".join(
            json.dumps(
                {"event": "process_started", "run": run, "sequence": 1, "at": ACCEPTED_AT + offset, "secret": BOOT}
            )
            + "\n"
            for run, offset in ((old_run, -5), (next_run, 5))
        )
    )
    events.chmod(0o600)
    save_private(path.with_suffix(".status.json"), {"checked_at": ACCEPTED_AT + 10, "state": "healthy", "tag": BOOT})
    with closing(Journal(path, "private-charger-identity")) as journal:
        ManagedRequests(journal)
        local = journal.start("private-start-token", START)["transactionId"]
        if vendor:
            token = vendor_attempt(journal, local, call)
            journal.mutation_finished(token, False)
        else:
            token = write_request(journal, local, state="uncertain", dispatched=True)
            journal.outcomes.record_owner_wire(OwnerWire(call, token, token, BOOT, STOP_ACTION, local, None))
        snapshot = list(journal.db.iterdump())
        lost = stop_incident_report(path, events, vendor=vendor)
        assert list(journal.db.iterdump()) == snapshot
        assert lost["wire"] == {
            "dispatch": "possible_dispatch",
            "reply": "missing",
            "reply_source": None,
            "joined_attempts": [],
        }
        assert lost["journal"]["request"]["request"] == reference(token)
        assert lost["journal"]["request"]["state"] == "uncertain"
        assert lost["journal"]["lifecycle"] == "open"
        assert lost["journal"]["charger_reported_stop_at"] is None
        assert [row["run"] for row in lost["observations"]] == [reference(old_run), reference(next_run)]
        assert lost["sampled_status"] == {"checked_at": ACCEPTED_AT + 10, "state": "healthy"}
        if vendor:
            assert "accepted_at" not in lost["journal"]["request"]
        else:
            assert lost["journal"]["request"]["accepted_at"] == ACCEPTED_AT
            assert lost["journal"]["request"]["classification"] == "process_replaced"

        journal.stop(
            "private-stop-token",
            {"transactionId": local, "meterStop": 102, "timestamp": "2026-11-23T18:32:00+01:00"},
        )
        closed = stop_incident_report(path, events, vendor=vendor)
        assert closed["journal"]["request"] == lost["journal"]["request"]
        assert closed["wire"] == lost["wire"]
        assert closed["journal"]["lifecycle"] == "closed"
        assert closed["journal"]["charger_reported_stop_at"] == "2026-11-23T17:32:00+00:00"
        assert closed["journal"]["pending_delivery"][-1] == {
            "event": "StopTransaction",
            "state": "queued",
            "reply_saved": False,
        }
        if not vendor:
            journal.db.execute(f"UPDATE managed_requests SET {STOP_COMPLETION_FIELDS} WHERE id=?", (token,))
            completed = stop_incident_report(path, events)
            assert completed["journal"]["request"]["state"] == "completed"
            assert completed["journal"]["request"]["session_stopped"] is True
            assert completed["wire"]["reply"] == "missing"
        report_text = json.dumps(closed)
        for secret in (BOOT, VENDOR_REQUEST, old_run, next_run, call, token, "private-", "meterStop", "transactionId"):
            assert secret not in report_text


# Intent: retain a real charger reply even when the first storage path fails.
# Why: an obsolete or ambiguous checkpoint cannot fill a gap in the original command's record.
@pytest.mark.parametrize("vendor", [False, True], ids=["managed", "vendor-app"])
@pytest.mark.parametrize("status", ["Accepted", "Rejected"])
def test_stop_report_uses_only_exact_retained_checkpoints(tmp_path, vendor, status):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    wire = uuid.uuid4().hex
    prefix = "retained_stop" if status == "Accepted" else "retained_transaction_reply"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("start-token", START)["transactionId"]
        if vendor:
            token = vendor_attempt(journal, local, wire)
            key = f"{prefix}_vendor:{wire}"
            correct = ForwardedReply(token, STOP_ACTION, wire, status)
            wrong = replace(correct, mutation=uuid.uuid4().hex)
            refusal = "BEFORE UPDATE OF wire_result ON vendor_command_scope"
        else:
            token = write_request(journal, local, dispatched=True)
            key = f"{prefix}_owner:{wire}"
            correct = OwnerWire(wire, token, token, BOOT, STOP_ACTION, local, None, status)
            if status == "Accepted":
                wrong = replace(correct, request=uuid.uuid4().hex)
            else:
                wrong = replace(correct, boot="old-boot")
                journal.outcomes.record_owner_wire(replace(correct, reply=None))
            refusal = "BEFORE INSERT ON owner_command_wires"
        journal.put(key, asdict(wrong))
        assert stop_incident_report(path, events, vendor=vendor)["wire"]["reply"] == "missing"
        binding_key = "mutation" if vendor else "request"
        duplicate = json.dumps(asdict(correct))[:-1] + f',"{binding_key}":"{uuid.uuid4().hex}"}}'
        journal.db.execute("UPDATE meta SET value=? WHERE key=?", (duplicate, key))
        assert stop_incident_report(path, events, vendor=vendor)["wire"]["reply"] == "missing"
        if status == "Accepted":
            source = "vendor" if vendor else "owner"
            other_key = f"retained_transaction_reply_{source}:{wire}"
            journal.put(other_key, asdict(correct))
            assert stop_incident_report(path, events, vendor=vendor)["wire"]["reply"] == "missing"
            journal.db.execute("DELETE FROM meta WHERE key=?", (other_key,))
        if not vendor and status == "Accepted":
            for unusable in (replace(correct, boot="broken\nboot"), replace(correct, wire="broken\ncall")):
                damaged_key = f"{prefix}_owner:{unusable.wire}"
                journal.put(damaged_key, asdict(unusable))
                assert not journal.outcomes.owner_wires("wire", unusable.wire)
                assert stop_incident_report(path, events)["wire"]["reply"] == "missing"
                journal.db.execute("DELETE FROM meta WHERE key=?", (damaged_key,))
            conflict = replace(correct, wire=uuid.uuid4().hex, local=local + 1, reply=None)
            journal.outcomes.record_owner_wire(conflict)
            journal.put(key, asdict(correct))
            assert stop_incident_report(path, events)["wire"]["reply"] == "unknown"
            journal.db.execute("DELETE FROM owner_command_wires WHERE wire=?", (conflict.wire,))
        journal.db.execute(f"CREATE TEMP TRIGGER refuse_primary {refusal} BEGIN SELECT RAISE(ABORT, 'test'); END")
        frame = [3, wire, {"status": status}]
        if vendor:
            captured = journal.outcomes.capture(token, STOP_ACTION, wire, frame)
            assert captured is not None and not journal.outcomes.publish(captured)
        else:
            journal.outcomes.record_owner_reply(replace(correct, reply=None), frame)
        saved = stop_incident_report(path, events, vendor=vendor)
        assert saved["wire"]["reply"] == status.lower()
        assert saved["wire"]["reply_source"] == "retained_checkpoint"
        assert saved["journal"]["lifecycle"] == "open"


# Intent: show the exact predecessors of a joined Stop, then select newer requests that have no dispatch record.
# Why: receipt overlap or a newer request should never take credit for a different wire reply.
def test_stop_report_keeps_joined_replies_with_their_original_attempt(tmp_path):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("start-token", START)["transactionId"]
        first = write_request(journal, local, dispatched=True)
        wire = uuid.uuid4().hex
        reply = OwnerWire(wire, first, first, BOOT, STOP_ACTION, local, None, "Rejected")
        journal.outcomes.record_owner_wire(reply)
        journal.outcomes.record_owner_wire(replace(reply, request=uuid.uuid4().hex, wire=uuid.uuid4().hex))
        orphan, orphan_wire = uuid.uuid4().hex, uuid.uuid4().hex
        journal.put(
            f"retained_stop_owner:{orphan_wire}",
            asdict(OwnerWire(orphan_wire, orphan, orphan, BOOT, STOP_ACTION, local, None, "Accepted")),
        )
        vendor = vendor_attempt(journal, local, uuid.uuid4().hex, result="Accepted")
        wrong_session = vendor_attempt(journal, local + 1, uuid.uuid4().hex, result="Rejected")
        joined = write_request(
            journal,
            local,
            dispatched=False,
            joined=True,
            local_attempts=[first, orphan],
            vendor_attempts=[vendor, wrong_session],
        )
        report = stop_incident_report(path, events)
        assert report["journal"]["request"]["request"] == reference(joined)
        assert report["wire"]["dispatch"] == "joined"
        assert report["wire"]["reply"] == "unknown"
        attempts = report["wire"]["joined_attempts"]
        assert [(attempt["origin"], attempt["request"], attempt["reply"]) for attempt in attempts] == [
            ("local", reference(first), "rejected"),
            ("local", reference(orphan), "unknown"),
            ("vendor", reference(vendor), "accepted"),
            ("vendor", reference(wrong_session), "unknown"),
        ]
        latest = write_request(journal, local, state="accepted", dispatched=False)
        report = stop_incident_report(path, events)
        assert report["journal"]["request"]["request"] == reference(latest)
        assert report["wire"]["dispatch"] == "not_sent"
        assert report["wire"]["reply"] == "unknown"
        assert not report["wire"]["joined_attempts"]
        exact = stop_incident_report(path, events, request_reference=reference(first))
        assert exact["journal"]["request"]["request"] == reference(first)
        assert exact["wire"]["dispatch"] == "possible_dispatch" and exact["wire"]["reply"] == "rejected"
        for absent in (first, reference(vendor), reference(uuid.uuid4().hex)):
            report = stop_incident_report(path, events, request_reference=absent)
            assert report["journal"]["available"] and report["journal"]["request"] is None
            assert report["wire"]["dispatch"] == report["wire"]["reply"] == "unknown"
        prepared = vendor_attempt(journal, local, uuid.uuid4().hex, result="prepared")
        report = stop_incident_report(path, events, vendor=True)
        assert report["journal"]["request"]["request"] == reference(prepared)
        assert report["wire"]["dispatch"] == "not_sent"


# Intent: validate a joined Pause reply against the same original claim in the engine and the report.
# Why: after both primary writes fail, only the original Pause ticket can recover the reply.
@pytest.mark.parametrize(
    "checkpoint",
    ["exact", "wrong-boot", "wrong-ticket", "unknown-request", "no-request", "wrong-key", "no-pause-result"],
)
def test_joined_owner_checkpoint_must_match_pause_claim(tmp_path, checkpoint):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("start-token", START)["transactionId"]
        pause, ticket, wire = (uuid.uuid4().hex for _ in range(3))
        insert_request(
            journal, pause, "pause", 2, {"_stop": {"ticket": ticket, "local": local, "boot": BOOT}}, state="running"
        )
        journal.db.execute(
            "CREATE TEMP TRIGGER refuse_primary BEFORE INSERT ON owner_command_wires "
            "BEGIN SELECT RAISE(ABORT, 'test'); END"
        )
        sent = OwnerWire(wire, pause, ticket, BOOT, STOP_ACTION, local, None)
        journal.outcomes.record_owner_wire(sent)
        reply = journal.outcomes.record_owner_reply(sent, [3, wire, {"status": "Accepted"}])
        key = f"retained_stop_owner:{wire}"
        assert journal.get(key) == asdict(reply)
        assert journal.db.execute("SELECT 1 FROM owner_command_wires").fetchone() is None
        changes = {
            "wrong-boot": {"boot": "different-boot"},
            "wrong-ticket": {"ticket": uuid.uuid4().hex},
            "unknown-request": {"request": uuid.uuid4().hex},
            "no-request": {"request": None},
        }
        if checkpoint in changes:
            journal.put(key, asdict(reply) | changes[checkpoint])
        elif checkpoint == "wrong-key":
            journal.db.execute("DELETE FROM meta WHERE key=?", (key,))
            journal.put(f"retained_transaction_reply_owner:{wire}", asdict(reply))
        joined = write_request(journal, local, dispatched=False, joined=1, owner_wire_attempts=[wire])
        if checkpoint == "no-pause-result":
            journal.db.executescript(
                "CREATE TABLE old_requests AS SELECT * FROM managed_requests;"
                "DROP TABLE managed_requests; ALTER TABLE old_requests RENAME TO managed_requests;"
            )
            journal.db.execute("UPDATE managed_requests SET result=NULL WHERE id=?", (pause,))
        report = stop_incident_report(path, events, request_reference=reference(joined))
        assert report["journal"]["available"] and report["journal"]["request"]["request"] == reference(joined)
    exact = checkpoint == "exact"
    with closing(Journal(path, "test-charger")) as journal:
        assert journal.outcomes.owner_wires("wire", wire) == ((reply,) if exact else ())
        journal.outcomes.retry_owner_writes()
        assert journal.outcomes.accepted_stop(local) is exact
        assert (journal.db.execute("SELECT 1 FROM owner_command_wires").fetchone() is not None) is exact
    expected = {
        "origin": "local",
        "request": reference(pause),
        "reply": "accepted",
        "reply_source": "retained_checkpoint",
    }
    assert report["wire"]["joined_attempts"] == ([expected] if exact else [])


# Intent: recover either original Stop reply after its Pause owns a newer ticket or is superseded.
# Why: a joined receipt must follow the exact prior wire even when both of that wire's primary writes were refused.
@pytest.mark.parametrize("supersession", ["new-ticket", "new-pause", "published-start"])
@pytest.mark.parametrize("late_reply", [False, True], ids=["reply-before", "reply-after"])
@pytest.mark.parametrize("status", ["Accepted", "Rejected"])
def test_replaced_pause_stop_claim_preserves_issued_wire(tmp_path, supersession, late_reply, status):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    pause, ticket, wire, next_ticket, replacement, hold = (uuid.uuid4().hex for _ in range(6))
    with closing(Journal(path, "test-charger")) as journal:
        journal.put("managed_control_intent", {"mode": "paused", "revision": 2})
        requests = ManagedRequests(journal)
        local = journal.start("start-token", START)["transactionId"]
        insert_request(journal, pause, "pause", 2, {"_pause": {"revision": 2, "hold": hold, "local": local}})
        with journal.atomic():
            requests.bind_pause_stop(requests.intent(), ticket, requests.pause_request(), local, BOOT)
        journal.db.execute(
            "CREATE TEMP TRIGGER refuse_wire BEFORE INSERT ON owner_command_wires "
            "WHEN NEW.action='RemoteStopTransaction' BEGIN SELECT RAISE(ABORT, 'test'); END"
        )
        sent = OwnerWire(wire, pause, ticket, BOOT, STOP_ACTION, local, None)
        journal.outcomes.record_owner_wire(sent)
        joined = write_request(journal, local, dispatched=False, joined=True, owner_wire_attempts=[wire])
        frame = [3, wire, {"status": status}]
        if not late_reply:
            journal.outcomes.record_owner_reply(sent, frame)
        if supersession == "new-ticket":
            with journal.atomic():
                requests.bind_pause_stop(requests.intent(), next_ticket, requests.pause_request(), local, BOOT)
        elif supersession == "new-pause":
            requests.accept(replacement, "pause", 2)
        else:
            with journal.atomic():
                requests.start_published(replacement, requests.intent(), 3)
        if supersession != "new-ticket":
            superseding_action = "pause" if supersession == "new-pause" else "start"
            assert requests.receipt(pause)["result"] == {
                "classification": f"superseded_by_{superseding_action}",
                "superseded_by": replacement,
            }
        if late_reply:
            journal.outcomes.record_owner_reply(sent, frame)
        reply = replace(sent, reply=status)
        prefix = "retained_stop" if status == "Accepted" else "retained_transaction_reply"
        key = f"{prefix}_owner:{wire}"
        assert journal.get(key) == asdict(reply)
        assert journal.outcomes.owner(pause).result[PAUSE_STOP_HISTORY] == {
            wire: {"ticket": ticket, "local": local, "boot": BOOT},
        }
        assert not journal.db.execute("SELECT 1 FROM owner_command_wires").fetchone()
        journal.stop("stop-token", {"transactionId": local, "meterStop": 120, "timestamp": START["timestamp"]})
        journal.db.execute(
            "UPDATE managed_requests SET result=json_set(result,'$._session_stop.closure_verified',json('true')) "
            "WHERE id=?",
            (joined,),
        )
        invalid = (
            replace(reply, boot="wrong-boot"),
            replace(reply, request=None),
            replace(reply, ticket=uuid.uuid4().hex),
            replace(reply, request=None, ticket=uuid.uuid4().hex),
            replace(reply, wire=uuid.uuid4().hex),
        )
        for damaged in invalid:
            damaged_key = f"{prefix}_owner:{damaged.wire}"
            journal.put(damaged_key, asdict(damaged))
            assert decode_retained_owner_reply(journal.db, asdict(damaged)) is None
            report = stop_incident_report(path, events, request_reference=reference(joined))
            assert not report["wire"]["joined_attempts"]
            journal.db.execute("DELETE FROM meta WHERE key=?", (damaged_key,))
        journal.put(key, asdict(reply))
        report = stop_incident_report(path, events, request_reference=reference(joined))
        assert report["wire"]["joined_attempts"] == [
            {
                "origin": "local",
                "request": reference(pause),
                "reply": status.lower(),
                "reply_source": "retained_checkpoint",
            }
        ]

    with closing(Journal(path, "test-charger")) as journal:
        requests = ManagedRequests(journal)
        ManagedSessionStop(SimpleNamespace(session=SimpleNamespace(journal=journal, gateway=Gateway(journal))))
        receipt = requests.receipt(joined)
        if status == "Accepted":
            assert receipt["state"] == "completed" and receipt["result"]["session_stopped"] is True
        else:
            assert receipt["state"] == "failed" and receipt["result"]["classification"] == "stop_rejected"
        journal.outcomes.retry_owner_writes()
        assert journal.outcomes.owner_wires("wire", wire) == (reply,)
        assert journal.get(key) is None
        if supersession == "new-ticket":
            with journal.atomic():
                requests.bind_pause_stop(requests.intent(), uuid.uuid4().hex, requests.pause_request(), local, BOOT)
            assert PAUSE_STOP_HISTORY not in journal.outcomes.owner(pause).result


# Intent: reopen a retained unnamed Stop reply alongside an older shutdown claim.
# Why: the older claim still binds Boot and session, while a different ticket can belong to internal protection.
@pytest.mark.parametrize("binding", ["exact", "wrong-boot", "wrong-local", "unrelated-ticket"])
def test_legacy_shutdown_checkpoint_must_match_original_target(tmp_path, binding):
    path = tmp_path / "journal.db"
    ticket, wire = uuid.uuid4().hex, uuid.uuid4().hex
    with closing(Journal(path, "test-charger")) as journal:
        ManagedRequests(journal)
        local = journal.start("start-token", START)["transactionId"]
        shutdown = {"ticket": ticket, "local": local, "boot": BOOT}
        changes = {
            "wrong-boot": {"boot": "different-boot"},
            "wrong-local": {"local": local + 1},
            "unrelated-ticket": {"ticket": uuid.uuid4().hex},
        }
        journal.put("trial_shutdown_attempt", shutdown | changes.get(binding, {}))
        reply = OwnerWire(wire, None, ticket, BOOT, STOP_ACTION, local, None, "Accepted")
        journal.put(f"retained_stop_owner:{wire}", asdict(reply))
    with closing(Journal(path, "test-charger")) as journal:
        journal.outcomes.retry_owner_writes()
        expected = binding in ("exact", "unrelated-ticket")
        assert journal.outcomes.accepted_stop(local, ticket=ticket) is expected
        assert (journal.db.execute("SELECT 1 FROM owner_command_wires").fetchone() is not None) is expected


# Intent: read the remaining facts in journals with no supplementary outcome tables and refuse an unsafe file.
# Why: reports are also needed after a rollback or when the installation is no longer present.
def test_stop_report_handles_older_and_unavailable_journals(tmp_path):
    path, events = tmp_path / "journal.db", tmp_path / "events.jsonl"
    assert not stop_incident_report(path, events)["journal"]["available"]
    assert not path.exists()
    with closing(sqlite3.connect(path)) as db:
        db.executescript(
            "CREATE TABLE managed_requests(id TEXT PRIMARY KEY,action TEXT,revision INTEGER,state TEXT,result TEXT);"
            "CREATE TABLE transactions(local INTEGER PRIMARY KEY,stop TEXT,vendor INTEGER);"
            "CREATE TABLE mutations(token TEXT PRIMARY KEY,origin TEXT,action TEXT,state TEXT);"
        )
        db.execute(
            "INSERT INTO managed_requests VALUES(?,?,?,?,?)",
            (
                uuid.uuid4().hex,
                STOP_SESSION,
                0,
                "uncertain",
                json.dumps({"_session_stop": {"local": 1000, "dispatched": True}}),
            ),
        )
        db.execute("INSERT INTO transactions VALUES(1000,'{}',NULL)")
        db.execute("INSERT INTO mutations VALUES(?,'vendor',?,'uncertain')", (uuid.uuid4().hex, STOP_ACTION))
        db.commit()
    path.chmod(0o600)
    local = stop_incident_report(path, events)
    assert local["journal"]["available"]
    assert local["journal"]["lifecycle"] == "closed"
    assert local["journal"]["charger_reported_stop_at"] is None
    assert local["wire"]["reply"] == "missing"
    vendor = stop_incident_report(path, events, vendor=True)
    assert vendor["journal"]["available"]
    assert vendor["journal"]["request"]["state"] == "uncertain"
    assert vendor["journal"]["lifecycle"] == "unbound"
    assert vendor["wire"]["dispatch"] == vendor["wire"]["reply"] == "unknown"
    path.chmod(0o644)
    assert not stop_incident_report(path, events, vendor=True)["journal"]["available"]
