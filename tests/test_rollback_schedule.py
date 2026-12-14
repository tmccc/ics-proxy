"""A stopped backup retains the original current preparation across a commissioned schedule change."""

import json
import shutil
import sqlite3
import time
from contextlib import closing

import pytest

from ics_proxy_core.engine.store import encoded, fingerprint
from tests.native_schedule_support import ORIGINAL_PLAN, SchedulePeer
from tests.process_helpers import process_rig
from tests.tls_support import tls as tls
from tools.check_proxy_rollback import check_rollback_backup, main

COMMISSION = "schedule_recommission_" + "a" * 32
ARMED = "schedule_recommission_" + "b" * 32
ARCHIVED = (
    "native_bounded_handover",
    "trial_baseline",
    "managed_current_capability",
    "managed_mode",
    "native_history_policy",
    "native_history_policy_acknowledgement",
)


# Model the commissioning journal on a copy, retaining the old 32 A preparation receipt byte for byte.
def recommission(backup, revision, when, archive_missing):
    with closing(sqlite3.connect(backup)) as db, db:
        meta = {k: json.loads(v) for k, v in db.execute("SELECT key,value FROM meta")}
        previous = {key: meta.get(key) for key in ARCHIVED}
        handover = previous["native_bounded_handover"]
        old = handover["spec"]
        schedule = {"planList": [ORIGINAL_PLAN], "defaultEco": {"mode": "Fast"}}
        assert old["saved_schedule_digest"] == fingerprint(schedule)
        plan = ORIGINAL_PLAN | {"startTime": 1410}
        new = old | {"saved_schedule_digest": fingerprint(schedule | {"planList": [plan]})}
        baseline = previous["trial_baseline"]
        (resource,) = baseline["resources"]
        assert resource["body"] == ORIGINAL_PLAN
        wire = {key: value for key, value in plan.items() if key not in ("ConnectorId", "maxEnergy")}
        wire.update(connectorId=plan["ConnectorId"], limitCurrent=plan["limitCurrent"] / 10, stopValue=360.0)
        armed = {
            "state": "armed",
            "old_spec": fingerprint(old),
            "new_spec": fingerprint(new),
            "old_plan": old["saved_schedule_digest"],
            "new_plan": new["saved_schedule_digest"],
            "pause": revision,
        }
        commissioned = armed | {
            "state": "commissioned",
            "previous": previous,
            "source": "verified_cloud_plan",
            "wire": fingerprint({"vendorId": "IoCharger", "messageId": "setPlan", "data": encoded(wire)}),
            "observed_digest": fingerprint("synthetic charger acknowledgement"),
            "at_epoch": when,
        }
        updates = {
            ARMED: armed,
            COMMISSION: commissioned,
            "native_bounded_handover": handover | {"spec": new, "generation": handover["generation"] + 1},
            "trial_baseline": baseline | {"resources": [resource | {"body": plan}]},
            "managed_current_capability": previous["managed_current_capability"] | {"spec_digest": fingerprint(new)},
            "managed_mode": previous["managed_mode"] | {"spec_digest": fingerprint(new)},
        }
        if archive_missing:
            identity, original = fingerprint(meta["identity"]), fingerprint(handover["original_history"])
            updates["native_history_archive_binding"] = {"identity": identity, "original": original}
            for state, spec in ((previous, old), (updates, new)):
                policy = {
                    "version": 1,
                    "mode": "archive_missing",
                    "identity_digest": identity,
                    "original_history_digest": original,
                    "spec_digest": fingerprint(spec),
                }
                state["native_history_policy"] = policy
                state["native_history_policy_acknowledgement"] = {"policy": policy, "charging_started": False}
        db.executemany("INSERT OR REPLACE INTO meta VALUES(?,?)", [(k, encoded(v)) for k, v in updates.items()])


# Intent: validate the original 32 A receipt and the exact schedule change before checking the latest Pause.
# Why: a later deployment must preserve evidence of the earlier ceiling without allowing unrelated drift.
@pytest.mark.parametrize("archive_missing", [False, True], ids=["strict", "archive-missing"])
async def test_schedule_recommissioned_backup(
    tmp_path, tls, unused_tcp_port_factory, monkeypatch, capsys, archive_missing
):
    port = unused_tcp_port_factory
    async with process_rig(
        tmp_path,
        tls,
        port(),
        port(),
        monkeypatch,
        current=32,
        native_peer=SchedulePeer,
        timing="fast-poll",
    ) as proxy:
        await proxy.start()
        status = await proxy.status()
        pauses = []
        for _ in range(2):
            revision = status["control_revision"]
            request = await proxy.request("pause", revision=revision)
            await proxy.completed_control(request["result"]["id"])
            status = await proxy.status(lambda s: s["local_hold_verified"] and s["control_revision"] == revision + 1)
            pauses.append((status["control_revision"], time.time()))
        (commission_revision, when), (backup_revision, _) = pauses
        config = proxy.rig.prepared.config

    archive = tmp_path / "archive"
    archive.mkdir(mode=0o700)
    backup = archive / "backup.sqlite"
    shutil.copy2(config.journal, backup)

    # Check that inspecting either a valid or a damaged backup leaves its bytes and directory untouched.
    def inspect():
        before = backup.read_bytes()
        result = check_rollback_backup(config, backup)
        assert backup.read_bytes() == before and list(archive.iterdir()) == [backup]
        return result

    original = inspect()
    assert original.backup_verified and original.pause_revision == backup_revision
    recommission(backup, commission_revision, when, archive_missing)
    assert inspect() == original
    saved = backup.read_bytes()
    assert main(["--config", str(tmp_path / "trial.json"), "--pre-update-backup", str(backup)]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "backup_verified": True,
        "reason": "settled_checkpointed_backup",
        "pause_revision": backup_revision,
    }
    assert backup.read_bytes() == saved and list(archive.iterdir()) == [backup]

    if archive_missing:
        for key, field in (
            ("native_history_policy_acknowledgement", "$.policy.spec_digest"),
            ("native_history_archive_binding", "$.original"),
        ):
            with closing(sqlite3.connect(backup)) as db, db:
                db.execute("UPDATE meta SET value=json_set(value,?,?) WHERE key=?", (field, "0" * 64, key))
            assert inspect().reason == "unresolved_current_preparation"
            backup.write_bytes(saved)

    # The earlier unsent attempt is optional, but must refer to the same operation.
    with closing(sqlite3.connect(backup)) as db, db:
        db.execute("UPDATE meta SET value=json_set(value,'$.pause',0) WHERE key=?", (ARMED,))
    assert not inspect().backup_verified
    with closing(sqlite3.connect(backup)) as db, db:
        db.execute("DELETE FROM meta WHERE key=?", (ARMED,))
    assert inspect() == original
    saved = backup.read_bytes()

    # A stale caller revision is valid for Pause. Its persisted hold identifies the actual owner revision.
    with closing(sqlite3.connect(backup)) as db, db:
        db.execute(
            "UPDATE managed_requests SET revision=0 WHERE action='pause' AND revision=?", (commission_revision - 1,)
        )
    assert inspect() == original

    # A missing 32 A preparation must not silently select the legacy 6 A path.
    backup.write_bytes(saved)
    with closing(sqlite3.connect(backup)) as db, db:
        db.execute("UPDATE meta SET value=json_set(value,'$.resume_limit',6) WHERE key='control'")
        db.execute("DELETE FROM meta WHERE key IN ('managed_current_prepare_intent','managed_current_capability')")
    assert inspect().reason == "unresolved_current_preparation"

    # The native and wire connector spellings cannot coexist, even in both otherwise matching baselines.
    backup.write_bytes(saved)
    with closing(sqlite3.connect(backup)) as db, db:
        for key, path in ((COMMISSION, "$.previous.trial_baseline"), ("trial_baseline", "$")):
            db.execute(
                "UPDATE meta SET value=json_set(value,?,2) WHERE key=?", (path + ".resources[0].body.connectorId", key)
            )
    assert inspect().reason == "unresolved_current_preparation"

    for key, field, value in (
        (COMMISSION, "state", "accepted"),
        (COMMISSION, "source", "unverified"),
        (COMMISSION, "observed_digest", "bad"),
        (COMMISSION, "previous.native_bounded_handover.spec.capability_digest", "0" * 64),
        (COMMISSION, "wire", "0" * 64),
        (COMMISSION, "pause", backup_revision + 1),
        (COMMISSION, "at_epoch", 1),
        (COMMISSION, "old_spec", "0" * 64),
        (COMMISSION, "new_plan", "0" * 64),
        (COMMISSION, "previous.managed_current_capability.max_current_a", 16),
        (COMMISSION, "previous.managed_current_capability.version", 1.0),
        (COMMISSION, "previous.native_history_policy", "unknown"),
        ("native_bounded_handover", "generation", 20),
        ("managed_current_capability", "native_ceiling_a", 16),
        ("trial_baseline", "resources[0].body.stopValue", 420),
        ("managed_current_prepare_intent", "stage", "native_write_intent"),
    ):
        backup.write_bytes(saved)
        with closing(sqlite3.connect(backup)) as db, db:
            db.execute("UPDATE meta SET value=json_set(value,?,?) WHERE key=?", ("$." + field, value, key))
        assert inspect().reason == "unresolved_current_preparation", (key, field)

    for statement, args in (
        ("DELETE FROM meta WHERE key=?", (COMMISSION,)),
        ("INSERT INTO meta SELECT ?,value FROM meta WHERE key=?", (ARMED, COMMISSION)),
        (
            "UPDATE meta SET value=json_set(value,'$.capability',"
            "json((SELECT value FROM meta WHERE key='managed_current_capability'))) "
            "WHERE key='managed_current_prepare_intent'",
            (),
        ),
        ("DELETE FROM managed_requests WHERE action='pause' AND revision=?", (commission_revision - 1,)),
        ("UPDATE managed_requests SET result='{}' WHERE action='pause' AND revision=?", (backup_revision - 1,)),
        ("DELETE FROM meta WHERE key='trial_shutdown_attempt'", ()),
        ("INSERT INTO transactions(local,connector,start) VALUES(100,1,'{}')", ()),
    ):
        backup.write_bytes(saved)
        with closing(sqlite3.connect(backup)) as db, db:
            db.execute(statement, args)
        assert not inspect().backup_verified, statement
