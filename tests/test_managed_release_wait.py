# Modified for the standalone iCS proxy repository.
"""Pending Stop classification distinguishes genuine closed delivery from unrelated or ambiguous debts."""

import sqlite3
from contextlib import closing

import pytest

from ics_proxy_core.engine.managed_release_wait import awaiting_known_stops, awaiting_observations, queued_known_stops
from ics_proxy_core.engine.store import Journal, encoded


# Intent: only exact closed mapped queued/inflight Stops qualify for a pre-effect wait.
# Why: this classifier must not broaden release retry to pending Starts, observations, unknown mappings or writes.
@pytest.mark.parametrize(
    "case,expected",
    [
        ("queued", True),
        ("inflight", True),
        ("empty", False),
        ("open", False),
        ("unknown", False),
        ("missing", False),
        ("changed_stop", False),
        ("wrong_local", False),
        ("rejected", False),
        ("ambiguous", False),
        ("start", False),
        ("observation", False),
        ("owner_pending", False),
        ("vendor_grant", False),
        ("vendor_marker", False),
        ("vendor_mutation", False),
        ("local_mutation", False),
    ],
)
def test_known_pending_stop_classifier(tmp_path, case, expected):
    j = Journal(tmp_path / "journal.db", "SYNTHETIC")
    stop = {"transactionId": 1001, "meterStop": 1100, "timestamp": "2026-01-01T00:01:00Z"}
    try:
        j.db.execute(
            "INSERT INTO transactions(local,connector,start,stop,vendor) VALUES(1001,1,?,?,9001)",
            (encoded({"meterStart": 1000}), encoded(stop)),
        )
        j.db.execute(
            "INSERT INTO outbox(token,action,payload,local,state) VALUES('stop','StopTransaction',?,1001,'queued')",
            (encoded(stop),),
        )
        if case in ("inflight", "rejected", "ambiguous"):
            j.db.execute("UPDATE outbox SET state=?", (case,))
        elif case == "empty":
            j.db.execute("DELETE FROM outbox")
        elif case == "open":
            j.db.execute("UPDATE transactions SET stop=NULL")
        elif case == "unknown":
            j.db.execute("UPDATE transactions SET vendor=NULL")
        elif case == "missing":
            j.db.execute("UPDATE outbox SET local=NULL")
        elif case == "wrong_local":
            j.db.execute("UPDATE outbox SET local=1002")
        elif case == "changed_stop":
            j.db.execute("UPDATE outbox SET payload=?", (encoded(stop | {"meterStop": 1200}),))
        elif case in ("start", "observation"):
            j.db.execute(
                "UPDATE outbox SET action=?", ("StartTransaction" if case == "start" else "StatusNotification",)
            )
        elif case == "owner_pending":
            j.put("control", {"start_pending": True})
        elif case == "vendor_grant":
            j.put("vendor_start_grant", {"token": "unbound", "local": None})
        elif case == "vendor_marker":
            j.put("uncertain_vendor_command", {"action": "RemoteStartTransaction"})
        elif case in ("vendor_mutation", "local_mutation"):
            j.mutation_intent("vendor" if case == "vendor_mutation" else "local", "RemoteStartTransaction", {})
        assert awaiting_known_stops(j) is expected
    finally:
        j.close()


# Intent: compare the exact stored Stop, including its storage class, without parsing or normalizing it.
# Why: a similar report is insufficient evidence that this closed transaction can wait for acknowledgement.
@pytest.mark.parametrize(
    "saved,queued,match",
    [
        ("A\x00B", "A\x00B", True),
        ("A\x00B", "A\x00C", False),
        ("A", "a", False),
        ("1", "1.0", False),
        (b"\xff", b"\xff", True),
        (b"\xff", b"\xfe", False),
        (b"same", "same", False),
        ("same", b"same", False),
        (None, "null", False),
    ],
)
def test_stop_equality_is_exact(tmp_path, saved, queued, match):
    with closing(Journal(tmp_path / "journal.db", "SYNTHETIC")) as j:
        j.db.execute("INSERT INTO transactions(local,connector,start,stop,vendor) VALUES(1,2,'start',?,0)", (saved,))
        j.db.execute("INSERT INTO outbox(token,action,payload,local) VALUES('stop','StopTransaction',?,1)", (queued,))
        assert awaiting_known_stops(j) is match
        assert queued_known_stops(j) is match
        assert not awaiting_observations(j)


# Intent: preserve a failed TEXT decode even when SQLite considers the Stop and the saved value equal.
# Why: corruption cannot turn an unreadable Stop into permission to wait or start a new session.
def test_identical_invalid_stop_text_still_fails_to_read(tmp_path):
    with closing(Journal(tmp_path / "journal.db", "SYNTHETIC")) as j:
        j.db.execute(
            "INSERT INTO transactions(local,connector,start,stop,vendor) VALUES(1,1,'start',CAST(X'ff' AS TEXT),9)"
        )
        j.db.execute(
            "INSERT INTO outbox(token,action,payload,local) VALUES('stop','StopTransaction',CAST(X'ff' AS TEXT),1)"
        )
        for classify in (awaiting_known_stops, queued_known_stops):
            with pytest.raises(sqlite3.OperationalError, match="decode"):
                classify(j)


# Intent: only routine mapped or unbound observations can accompany a known Stop, in the allowed states.
# Why: the early Return wait and the queued-only Start gate intentionally differ on in-flight and recovered debt.
@pytest.mark.parametrize(
    "local,state,can_wait",
    [
        (None, "queued", True),
        (1, "inflight", True),
        (1, "rejected", False),
        (1, "ambiguous", False),
        (2, "queued", False),
        (3, "queued", False),
        (1, "unknown", False),
    ],
)
def test_observations_and_stop_waits(tmp_path, local, state, can_wait):
    with closing(Journal(tmp_path / "journal.db", "SYNTHETIC")) as j:
        assert not awaiting_observations(j)
        j.db.execute(
            "INSERT INTO transactions(local,connector,start,stop,vendor) VALUES(1,1,'a','x',9),(2,1,'b','y',NULL)"
        )
        j.db.execute(
            "INSERT INTO outbox(token,action,payload,local,state) VALUES('meter','MeterValues','{}',?,?)",
            (local, state),
        )
        assert awaiting_observations(j) is can_wait
        assert not awaiting_known_stops(j) and not queued_known_stops(j)
        j.db.execute("INSERT INTO outbox(token,action,payload,local) VALUES('stop','StopTransaction','x',1)")
        assert not awaiting_observations(j)
        assert awaiting_known_stops(j) is can_wait
        assert queued_known_stops(j) is (can_wait and state == "queued")
        j.put("malformed_stop:1", {"recovered": True})
        assert awaiting_known_stops(j) is can_wait
        assert not queued_known_stops(j)


# Intent: do not read session evidence for an empty queue, but propagate errors once there is work.
# Why: an unrelated broken read should neither stop the empty fast path nor make an uncertain wait eligible.
def test_known_stop_empty_queue_short_circuits(tmp_path, monkeypatch):
    # Make any attempt to read session evidence observable.
    def unavailable():
        raise sqlite3.OperationalError("session read failed")

    with closing(Journal(tmp_path / "journal.db", "SYNTHETIC")) as j:
        monkeypatch.setattr(j, "active", unavailable)
        assert not awaiting_known_stops(j) and not queued_known_stops(j)
        j.db.execute("INSERT INTO outbox(token,action,payload) VALUES('stop','StopTransaction','{}')")
        with pytest.raises(sqlite3.OperationalError, match="session read failed"):
            awaiting_known_stops(j)


# Intent: stop scanning at the first disqualifier, close the cursor on every exit and propagate mid-read errors.
# Why: a large outage backlog must not move report bodies into Python or change the owner's transaction boundary.
@pytest.mark.parametrize("classify", [awaiting_known_stops, awaiting_observations])
def test_wait_scan_is_streamed_and_closed(tmp_path, classify):
    with closing(Journal(tmp_path / "journal.db", "SYNTHETIC")) as j, j.atomic():
        payload = "meter" * 1000
        j.db.executemany(
            "INSERT INTO outbox(token,action,payload) VALUES(?,?,?)",
            [("1", "Unknown", payload), ("2", "MeterValues", payload), ("3", "MeterValues", payload)],
        )
        reads = []

        # Inspect the projected columns and interrupt the second row of a streamed scan.
        def observe(cursor, values):
            row = sqlite3.Row(cursor, values)
            if "action" in row.keys():
                assert payload not in values
                reads.append(cursor)
                if len(reads) == 2:
                    raise sqlite3.OperationalError("interrupted queue scan")
            return row

        j.db.row_factory = observe
        assert not classify(j)
        assert len(reads) == 1
        with pytest.raises(sqlite3.ProgrammingError, match="closed cursor"):
            reads[0].fetchone()
        reads.clear()
        j.db.execute("UPDATE outbox SET action='MeterValues' WHERE token='1'")
        with pytest.raises(sqlite3.OperationalError, match="interrupted queue scan"):
            classify(j)
        with pytest.raises(sqlite3.ProgrammingError, match="closed cursor"):
            reads[-1].fetchone()
        assert j.db.in_transaction
