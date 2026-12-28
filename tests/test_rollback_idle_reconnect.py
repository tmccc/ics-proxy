"""Only an exact completed recovery supersedes an old idle introduction."""

import json
import sqlite3
from contextlib import closing

import pytest

from tools.check_proxy_rollback import backup_ordinary_settled


# Intent: match both completed commands and the charger acknowledgement to the earlier zero hold.
# Why: a later revision alone cannot prove that the prior hold has settled.
@pytest.mark.parametrize(
    "damage",
    [
        None,
        "current",
        "revision",
        "session",
        "missing",
        "closure",
        "reason",
        "unrelated",
        "unverified",
        "native",
        "failed",
        "time",
        "missing_pause_local",
        "no_separate_pause",
        "pause_local",
        "ticket",
        "boot",
        "duplicate",
        "started",
        "lost",
        "retry",
        "limit",
        "wire_session",
        "rejected",
        "malformed",
        "no_proof",
        "unfinished",
        "pending",
    ],
)
def test_superseded_idle_introduction(damage):
    pause_id, return_id, ticket, boot = [ch * 32 for ch in "abcd"]
    hold = dict(
        state="holding",
        reason="restricted_introduction",
        revision=4,
        local=None,
        start=None,
        selected_a=32,
        at_epoch=100,
    )
    proof = dict(
        prior_fault={"classification": "owner_release_unconfirmed", "at_epoch": 110},
        zero_hold_retained=True,
        charging_started=False,
        pause_request=pause_id,
        boot_observation=boot,
        native_digest="d" * 64,
        revision=5,
        at_epoch=130,
    )
    meta = dict(managed_ordinary_recovery=hold, managed_release_reconciliation=proof)
    pause = dict(
        pause_verified=True, accepted_at=120, completed_at=140, _pause=dict(revision=5, local=None, hold=ticket)
    )
    returned = dict(
        app_control_enabled=True, charging_started=False, _return=dict(ticket=ticket, boot=boot, local=None)
    )
    changes = {
        "current": (hold, "revision", 7),
        "revision": (proof, "revision", 6),
        "session": (hold, "local", 42),
        "closure": (hold, "owner_closure", 25),
        "reason": (hold, "reason", "ordinary_session_closure_pending"),
        "unrelated": (proof["prior_fault"], "classification", "another_fault"),
        "unverified": (proof, "zero_hold_retained", False),
        "native": (proof, "native_digest", ""),
        "failed": (pause, "pause_verified", False),
        "time": (proof["prior_fault"], "at_epoch", 145),
        "pause_local": (pause["_pause"], "local", 12),
        "ticket": (returned["_return"], "ticket", "e" * 32),
        "boot": (returned["_return"], "boot", "a" * 32),
        "started": (returned, "charging_started", True),
        "malformed": (pause, "completed_at", float("inf")),
    }
    if damage in changes:
        target, key, value = changes[damage]
        target[key] = value
    if damage == "missing_pause_local":
        del pause["_pause"]["local"]
    if damage == "missing":
        del hold["local"]
    if damage == "no_proof":
        del meta["managed_release_reconciliation"]
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE managed_requests (id, action, revision, state, result)")
        db.execute("CREATE TABLE owner_command_wires (request,action,boot,local,limit_a,reply)")
        for ident, action, revision, outcome in [
            (pause_id, "pause", 4, pause),
            (return_id, "app_control", 5, returned),
        ]:
            state = "running" if damage == "pending" and action == "app_control" else "completed"
            db.execute(
                "INSERT INTO managed_requests VALUES (?,?,?,?,?)", (ident, action, revision, state, json.dumps(outcome))
            )
        if damage == "duplicate":
            db.execute(
                "INSERT INTO managed_requests SELECT ?,action,revision,state,result "
                "FROM managed_requests WHERE revision=4",
                ("e" * 32,),
            )
        if damage != "lost":
            db.execute(
                "INSERT INTO owner_command_wires VALUES (?,?,?,?,?,?)",
                (
                    return_id,
                    "SetChargingProfile",
                    boot,
                    42 if damage == "wire_session" else None,
                    16 if damage == "limit" else 32,
                    "Rejected" if damage == "rejected" else "Accepted",
                ),
            )
        if damage == "retry":
            db.execute("INSERT INTO owner_command_wires SELECT * FROM owner_command_wires")
        db.execute("PRAGMA query_only=ON")
        revision = {"unfinished": 5, "no_separate_pause": 6}.get(damage, 7)
        assert backup_ordinary_settled(db, meta, revision) is (damage is None)
