"""Durable acceptance, session correlation and cloud delivery for the iCS proxy."""

from __future__ import annotations

import hashlib
import json
import math
import os
import sqlite3
import stat
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO


class RecoveryRequiredError(RuntimeError):
    """An uncertain remote outcome needs reconciliation instead of automatic replay."""


class JournalOwnerBusyError(RecoveryRequiredError):
    """Another process still holds the journal's exclusive owner lock."""


class ReleaseDeferredError(RecoveryRequiredError):
    """An owner release was withheld before the positive profile reached the transport."""


class ConflictError(ValueError):
    """A retry contradicts an already accepted fact."""


class StopMeterRegressionError(ConflictError):
    """A closing meter reading is lower than the accepted Start reading."""


class StationZeroStorageError(sqlite3.Error):
    """Storing the reserved station-zero profile intent or reply failed."""


class JournalStartBusy(sqlite3.OperationalError):
    """The journal's write lock was busy before the requested transaction started."""


# Keep a smaller archive of raw meter samples alongside the routine rejection digest ledger.
REJECTED_METER_CAPACITY = 256


# Encode deterministically and reject non-finite JSON before anything is accepted.
def encoded(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


# Fingerprint the complete request; a reused CALL id must not silently change its meaning.
def fingerprint(value: Any) -> str:
    return hashlib.sha256(encoded(value).encode()).hexdigest()


# Compare recovered timestamps in UTC while leaving the wire report's original format untouched.
def _reported_stop_time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.astimezone(UTC) if parsed.tzinfo is not None else None
    except ValueError, OverflowError:
        return None


# Charger reports can omit the subsecond part that was available in the independent native history.
def _same_recovered_stop(payload: dict[str, Any], stop: dict[str, Any]) -> bool:
    from .native_start_attempts import start_millisecond_range

    stamp = payload.get("timestamp")
    received = _reported_stop_time(stamp)
    saved = _reported_stop_time(stop.get("timestamp"))
    meter = payload.get("meterStop")
    return (
        isinstance(stamp, str)
        and received is not None
        and saved is not None
        and int(saved.replace(microsecond=0).timestamp()) * 1000 + saved.microsecond // 1000
        in start_millisecond_range(stamp, received)
        and type(meter) in (int, float)
        and meter == stop.get("meterStop")
    )


# The saved native proof must provide the canonical Stop's measured time and meter.
def _record_supports_recovered_stop(native: dict[str, Any], payload: dict[str, Any]) -> bool:
    stop_at = _reported_stop_time(payload.get("timestamp"))
    local, meter = native.get("transactionId"), native.get("meterStop")
    seconds, milliseconds = native.get("stopTime"), native.get("stopMs", 0)
    return (
        stop_at is not None
        and type(local) is int
        and local == payload["transactionId"]
        and type(meter) is int
        and meter == payload["meterStop"]
        and type(seconds) is int
        and seconds == stop_at.replace(microsecond=0).timestamp()
        and type(milliseconds) is int
        and 0 <= milliseconds < 1000
        and milliseconds * 1000 == stop_at.microsecond
    )


# State with another filesystem name cannot share this pathname's SQLite and owner locks.
def require_single_state_file(info: os.stat_result) -> None:
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise RecoveryRequiredError("journal state must use regular files without hard links")


@dataclass(frozen=True)
class Delivery:
    """One durable cloud request, still expressed using local transaction ids."""

    token: str
    action: str
    payload: dict[str, Any]
    transaction: int | None
    state: str


class Journal:
    """A private SQLite WAL journal; failures propagate before any successful charger reply."""

    # Open the journal for its exclusive owner and recover interrupted sends conservatively.
    def __init__(
        self,
        path: Path,
        identity: str,
        capacity: int = 10000,
        *,
        check_existing: Callable[[sqlite3.Connection], None] | None = None,
        require_existing: bool = False,
    ) -> None:
        import fcntl

        self.path = path
        self.identity = identity
        self.capacity = capacity
        self._vendor_stop_followers: Counter[str] = Counter()
        if require_existing and not path.is_file():
            raise RecoveryRequiredError("the existing charger journal is required")
        path.parent.mkdir(parents=True, exist_ok=True)
        # Failed construction must release both the private lock and database handle.
        with ExitStack() as cleanup:
            descriptor = os.open(str(path) + ".lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
            self._lock = cleanup.enter_context(os.fdopen(descriptor, "r+b"))
            require_single_state_file(os.fstat(descriptor))
            try:
                fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise JournalOwnerBusyError("journal already has an active owner") from None
            for state in (path, Path(str(path) + "-wal"), Path(str(path) + "-shm"), Path(str(path) + "-journal")):
                try:
                    info = state.lstat()
                except FileNotFoundError:
                    continue
                require_single_state_file(info)
            os.fchmod(descriptor, 0o600)
            from .command_outcomes import CommandOutcomes
            from .control_state import ControlAuthority
            from .installation_lifecycle import InstallationLifecycle
            from .managed_records import CurrentChangeJournal, ManagedFaultJournal
            from .retired_schedules import schedule_history
            from .start_lifecycle import StartLifecycle

            self.retired_plan_ids: frozenset[int] = frozenset()
            if path.exists():
                # Inspect under the same exclusive lock before opening a writable connection or normalizing rows.
                with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as existing:
                    if check_existing is not None:
                        check_existing(existing)
                    self.retired_plan_ids = schedule_history(existing)
            database = path.resolve().as_uri() + "?mode=rw" if require_existing else path
            self.db = sqlite3.connect(database, uri=require_existing, isolation_level=None)
            cleanup.callback(self.db.close)
            self.control = ControlAuthority(self)
            self.phase = InstallationLifecycle(self)
            self.starts = StartLifecycle(self)
            self.outcomes = CommandOutcomes(self)
            self.current_change = CurrentChangeJournal(self)
            self.fault = ManagedFaultJournal(self)
            self._initialize(path, identity)
            self.outcomes.recover_transaction_replies()
            self._recover_deliveries()
            self.outcomes.recover_owner_start()
            cleanup.pop_all()

    # Validate the private database and recover only known incomplete operations.
    def _initialize(self, path: Path, identity: str) -> None:
        os.chmod(path, 0o600)
        self.db.row_factory = sqlite3.Row
        if self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'").fetchone():
            old_identity = self.get("identity")
            if old_identity is not None and old_identity != identity:
                raise ConflictError("journal belongs to another charger")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA foreign_keys=ON")
        if self.db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise RecoveryRequiredError("journal integrity check failed")
        self._owner_schema = self._read_owner_schema()
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS transactions(
                local INTEGER PRIMARY KEY, connector INTEGER NOT NULL, start TEXT UNIQUE NOT NULL,
                stop TEXT, vendor INTEGER, live INTEGER NOT NULL DEFAULT 0);
            CREATE UNIQUE INDEX IF NOT EXISTS one_open_connector ON transactions(connector) WHERE stop IS NULL;
            CREATE TABLE IF NOT EXISTS receipts(
                token TEXT PRIMARY KEY, action TEXT NOT NULL, digest TEXT NOT NULL, response TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox(
                seq INTEGER PRIMARY KEY AUTOINCREMENT, token TEXT UNIQUE NOT NULL, action TEXT NOT NULL,
                payload TEXT NOT NULL, local INTEGER, state TEXT NOT NULL DEFAULT 'queued');
            CREATE TABLE IF NOT EXISTS delivery_replies(
                token TEXT PRIMARY KEY REFERENCES outbox(token) ON DELETE CASCADE,
                action TEXT NOT NULL, payload TEXT NOT NULL, local INTEGER, answer TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS delivery_reply_authorization(
                token TEXT PRIMARY KEY REFERENCES delivery_replies(token) ON DELETE CASCADE,
                sequence INTEGER NOT NULL, observed REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS transient_delivery_retries(
                token TEXT PRIMARY KEY REFERENCES outbox(token) ON DELETE CASCADE,
                identity TEXT NOT NULL, errors INTEGER NOT NULL, next_epoch REAL NOT NULL, reply_digest TEXT NOT NULL);
            CREATE TRIGGER IF NOT EXISTS retire_delivery_reply AFTER UPDATE OF state ON outbox
                WHEN NEW.state!='inflight' BEGIN DELETE FROM delivery_replies WHERE token=NEW.token; END;
            CREATE TABLE IF NOT EXISTS mutations(
                token TEXT PRIMARY KEY, origin TEXT NOT NULL, action TEXT NOT NULL,
                digest TEXT NOT NULL, state TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS vendor_command_scope(
                mutation TEXT PRIMARY KEY REFERENCES mutations(token) ON DELETE CASCADE,
                request TEXT NOT NULL, vendor_epoch INTEGER NOT NULL, charger_boot TEXT,
                wire_request TEXT NOT NULL, local INTEGER, profile INTEGER, wire_result TEXT);
            CREATE TABLE IF NOT EXISTS transaction_clock_discontinuities(
                local INTEGER PRIMARY KEY REFERENCES transactions(local),
                start_timestamp TEXT NOT NULL,stop_timestamp TEXT NOT NULL,observed_at_epoch REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS rejected_observations(
                token TEXT PRIMARY KEY,action TEXT NOT NULL,digest TEXT NOT NULL,local INTEGER,
                code TEXT,prior_state TEXT NOT NULL,recorded_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS rejected_meter_payloads(
                token TEXT PRIMARY KEY REFERENCES rejected_observations(token) ON DELETE CASCADE,
                vendor INTEGER NOT NULL, payload TEXT NOT NULL);
        """)
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(transactions)")}
        for name in ("start_info", "stop_info"):
            if name not in columns:
                self.db.execute("ALTER TABLE transactions ADD COLUMN " + name + " TEXT")
        self._migrate_vendor_ids()
        self.outcomes.initialize()
        self.db.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_open_vendor ON transactions(vendor) WHERE stop IS NULL")
        with self.atomic():
            old = self.get("identity")
            if old is not None and old != identity:
                raise ConflictError("journal belongs to another charger")
            self.put("identity", identity)
            # A prepared command never crossed dispatch. Leave legacy and dispatched records unresolved.
            grant = self.get("vendor_start_grant", {})
            if (
                grant.get("prepared") is True
                and self.db.execute(
                    "SELECT 1 FROM vendor_command_scope WHERE mutation=? AND wire_result='prepared'",
                    (grant.get("mutation"),),
                ).fetchone()
            ):
                self.put("vendor_start_grant", {})
            self._retire_prepared_profile_aliases()
            self.db.execute(
                "DELETE FROM mutations WHERE state='pending' AND token IN "
                "(SELECT mutation FROM vendor_command_scope WHERE wire_result IN ('prepared','prepared_new_profile'))"
            )
            self.outcomes.recover_saved()
            self.db.execute(
                "UPDATE mutations SET state='uncertain' WHERE state='pending' AND token IN "
                "(SELECT mutation FROM vendor_command_scope WHERE wire_result='dispatched')"
            )

    # A journal either has both owner tables with valid references, or keeps its original schema.
    def _read_owner_schema(self) -> bool:
        tables = dict(
            self.db.execute("SELECT name,type FROM sqlite_schema WHERE name IN ('owner_sessions','owner_meter_values')")
        )
        if not tables:
            return False
        if (
            tables != {"owner_sessions": "table", "owner_meter_values": "table"}
            or self.db.execute("PRAGMA foreign_key_check(owner_sessions)").fetchone() is not None
            or self.db.execute("PRAGMA foreign_key_check(owner_meter_values)").fetchone() is not None
        ):
            raise RecoveryRequiredError("journal owner session schema is incomplete or inconsistent")
        return True

    # Use individual statements so creation, the Start and its receipt share the same commit.
    def _create_owner_schema(self) -> None:
        self.db.execute("CREATE TABLE owner_sessions(local INTEGER PRIMARY KEY REFERENCES transactions(local))")
        self.db.execute(
            "CREATE TABLE owner_meter_values(local INTEGER NOT NULL REFERENCES owner_sessions(local), "
            "sequence INTEGER NOT NULL, token TEXT UNIQUE NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(local,sequence))"
        )

    # Callbacks in the first Start can see its uncommitted schema without caching it across rollback.
    def _has_owner_schema(self) -> bool:
        return self._owner_schema or (
            self.db.in_transaction
            and self.db.execute("SELECT 1 FROM sqlite_schema WHERE name='owner_sessions'").fetchone() is not None
        )

    # Recover independent delivery faults after an exact forwarded reply can retire its own timeout.
    def _recover_deliveries(self) -> None:
        with self.atomic():
            # An upstream Start may have been accepted before its response was lost.
            self.db.execute(
                "UPDATE outbox SET state='ambiguous' WHERE state='inflight' AND action='StartTransaction' "
                "AND NOT EXISTS(SELECT 1 FROM delivery_replies r WHERE r.token=outbox.token)"
            )
            self.db.execute(
                "UPDATE outbox SET state='queued' WHERE state='inflight' "
                "AND NOT EXISTS(SELECT 1 FROM delivery_replies r WHERE r.token=outbox.token)"
            )
            self.db.execute("UPDATE transactions SET live=0")
            self._recover_delivery_fault()

    # Keep the lifecycle delivery's own recovery proof when an independent forwarded outcome settles.
    def _recover_delivery_fault(self) -> None:
        head = self.next_delivery()
        if head is not None and head.action == "StartTransaction" and head.state == "ambiguous":
            from .managed_start_delivery import supersede_unknown_start_retry

            supersede_unknown_start_retry(self, head, restarting=True)
        elif head is not None and head.action == "StopTransaction" and head.state == "rejected":
            from .managed_stop_delivery import latch_rejected_stop

            latch_rejected_stop(self, head)

    # Undo only fresh profile aliases retired before dispatch and before any resource was recorded.
    def _retire_prepared_profile_aliases(self) -> None:
        prepared = {
            row[0]
            for row in self.db.execute(
                "SELECT profile FROM vendor_command_scope JOIN mutations ON mutation=token "
                "WHERE state='pending' AND action='SetChargingProfile' AND origin='vendor' "
                "AND wire_result='prepared_new_profile'"
            )
        }
        if not prepared:
            return
        resources = set()
        if self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='trial_resources'").fetchone():
            resources = {row[0] for row in self.db.execute("SELECT key FROM trial_resources")}
        profiles = self.get("vendor_profiles", {})
        retained = {
            vendor: local
            for vendor, local in profiles.items()
            if local not in prepared or f"profile:{local}" in resources
        }
        if retained != profiles:
            self.put("vendor_profiles", retained)

    # Preserve history while allowing a cloud ID to recur only after its previous lifecycle has drained.
    def _migrate_vendor_ids(self) -> None:
        unique_vendor = any(
            row["unique"]
            and [column["name"] for column in self.db.execute("PRAGMA index_info(" + row["name"] + ")")] == ["vendor"]
            and not row["partial"]
            for row in self.db.execute("PRAGMA index_list(transactions)")
        )
        if not unique_vendor:
            return
        expected = {"local", "connector", "start", "stop", "vendor", "live", "start_info", "stop_info"}
        if {row["name"] for row in self.db.execute("PRAGMA table_info(transactions)")} != expected or self.db.execute(
            "SELECT 1 FROM sqlite_master WHERE tbl_name='transactions' AND "
            "(type='trigger' OR type='index' AND sql IS NOT NULL "
            "AND name NOT IN ('one_open_connector','one_open_vendor'))"
        ).fetchone():
            raise RecoveryRequiredError("transaction mapping migration cannot discard an unknown schema extension")
        self.db.execute("PRAGMA foreign_keys=OFF")
        try:
            with self.atomic():
                self.db.execute(
                    "CREATE TABLE transactions_new(local INTEGER PRIMARY KEY,connector INTEGER NOT NULL,"
                    "start TEXT UNIQUE NOT NULL,stop TEXT,vendor INTEGER,live INTEGER NOT NULL DEFAULT 0,"
                    "start_info TEXT,stop_info TEXT)"
                )
                self.db.execute(
                    "INSERT INTO transactions_new(local,connector,start,stop,vendor,live,start_info,stop_info) "
                    "SELECT local,connector,start,stop,vendor,live,start_info,stop_info FROM transactions"
                )
                self.db.execute("DROP TABLE transactions")
                self.db.execute("ALTER TABLE transactions_new RENAME TO transactions")
                self.db.execute("CREATE UNIQUE INDEX one_open_connector ON transactions(connector) WHERE stop IS NULL")
                self.db.execute("CREATE UNIQUE INDEX one_open_vendor ON transactions(vendor) WHERE stop IS NULL")
                if self.db.execute("PRAGMA foreign_key_check").fetchone() is not None:
                    raise RecoveryRequiredError("transaction mapping migration failed its history reference check")
        finally:
            self.db.execute("PRAGMA foreign_keys=ON")

    # Commit all related facts together, or publish none of them.
    @contextmanager
    def atomic(self, *, retry_busy: bool = False) -> Iterator[None]:
        try:
            self.db.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            if (
                retry_busy
                and getattr(error, "sqlite_errorcode", None) == sqlite3.SQLITE_BUSY
                and not self.db.in_transaction
            ):
                raise JournalStartBusy(str(error)) from error
            raise
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    # A final report may retain process ownership after SQLite has closed.
    def retain_ownership(self) -> BinaryIO:
        return os.fdopen(os.dup(self._lock.fileno()), "rb")

    # Close the durable store and release its single-owner lock.
    def close(self) -> None:
        self.db.close()
        self._lock.close()

    # Read a typed JSON setting without carrying authentication material.
    def get(self, key: str, default: Any = None) -> Any:
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    # Store a setting inside the caller's transaction when one exists.
    def put(self, key: str, value: Any) -> None:
        self.db.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (key, encoded(value)))

    # New trial sessions need a durable identity-bound allocation boundary; old receipts and Stop remain readable.
    def require_allocation(self) -> None:
        if self.phase.read().value is None:
            return
        proof = self.get("trial_allocation")
        counter = self.get("next_transaction")
        maximum = self.db.execute("SELECT MAX(local) FROM transactions").fetchone()[0]
        if (
            not isinstance(proof, dict)
            or type(proof.get("version")) is not int
            or proof.get("version") != 1
            or set(proof)
            != {"version", "identity_digest", "hardware_digest", "observed_at", "digest", "count", "floor"}
            or proof.get("identity_digest") != fingerprint(self.identity)
            or any(
                not isinstance(proof.get(key), str)
                or len(proof[key]) != 64
                or any(character not in "0123456789abcdef" for character in proof[key])
                for key in ("hardware_digest", "digest")
            )
            or type(proof.get("count")) is not int
            or not 0 <= proof["count"] <= 10000
            or type(proof.get("observed_at")) not in (int, float)
            or not math.isfinite(proof["observed_at"])
            or not 0 < proof["observed_at"]
            or type(proof.get("floor")) is not int
            or type(counter) is not int
            or not 1000 <= proof["floor"] <= counter < 2**31 - 1
            or maximum is not None
            and counter < maximum
        ):
            raise RecoveryRequiredError("new sessions require a verified durable allocation boundary")

    # Reserve lifecycle storage independently of observations; every accepted open Start retains room for its Stop.
    def enqueue(
        self, action: str, payload: dict[str, Any], local: int | None = None, *, _reserved_stop: bool = False
    ) -> str:
        if local is not None and self.is_owner_session(local):
            if action != "MeterValues" or payload.get("transactionId") != local:
                raise ConflictError("owner-authorized session reports cannot enter vendor delivery")
            return self._retain_owner_meter(local, payload)
        if _reserved_stop:
            row = self.db.execute("SELECT stop FROM transactions WHERE local=?", (local,)).fetchone()
            if (
                action != "StopTransaction"
                or row is None
                or row["stop"] != encoded(payload)
                or self.db.execute(
                    "SELECT 1 FROM outbox WHERE action='StopTransaction' AND local=?", (local,)
                ).fetchone()
            ):
                raise ConflictError("Stop delivery does not consume an accepted transaction reservation")
        elif action in ("StartTransaction", "StopTransaction"):
            pending = self.db.execute(
                "SELECT COUNT(*) FROM outbox WHERE action IN ('StartTransaction','StopTransaction')"
            ).fetchone()[0]
            reserved = self.db.execute("SELECT COUNT(*) FROM transactions WHERE stop IS NULL").fetchone()[0]
            if pending + reserved + 1 > max(2, self.capacity):
                raise RecoveryRequiredError("lifecycle journal capacity reached; event was not accepted")
        elif (
            self.db.execute(
                "SELECT COUNT(*) FROM outbox WHERE action NOT IN ('StartTransaction','StopTransaction')"
            ).fetchone()[0]
            >= self.capacity
        ):
            raise RecoveryRequiredError("observation journal capacity reached; event was not accepted")
        token = "e-" + uuid.uuid4().hex
        self.db.execute(
            "INSERT INTO outbox(token,action,payload,local) VALUES(?,?,?,?)", (token, action, encoded(payload), local)
        )
        return token

    # Observations keep their normal publication identity and commit with their receipt.
    def _retain_owner_meter(self, local: int, payload: dict[str, Any]) -> str:
        token = "e-" + uuid.uuid4().hex
        with nullcontext() if self.db.in_transaction else self.atomic():
            self.db.execute(
                "INSERT INTO owner_meter_values(local,sequence,token,payload) "
                "SELECT ?,COALESCE(MAX(sequence),0)+1,?,? FROM owner_meter_values WHERE local=?",
                (local, token, encoded(payload), local),
            )
            self._trim_owner_meters()
        return token

    # Roll over the raw sample window when accepting a sample, preserving history on open or idle upgrade.
    def _trim_owner_meters(self) -> None:
        self.db.execute(
            "DELETE FROM owner_meter_values WHERE (local,sequence) IN ("
            "SELECT local,sequence FROM owner_meter_values ORDER BY local,sequence "
            "LIMIT MAX(0,(SELECT COUNT(*) FROM owner_meter_values)-?))",
            (max(1, self.capacity),),
        )

    # Scope CALL-id reuse to a newly authenticated charger connection, while lifecycle bodies retain their identity.
    def connection_epoch(self) -> int:
        with self.atomic():
            epoch = int(self.get("connection_epoch", 0)) + 1
            self.put("connection_epoch", epoch)
        return epoch

    # Keep the exact earlier mutation while a queued vendor Stop can still need its reply after closure.
    @contextmanager
    def retain_vendor_stop_predecessors(self, mutations: tuple[str, ...]) -> Iterator[None]:
        self._vendor_stop_followers.update(mutations)
        try:
            yield
        finally:
            for mutation in mutations:
                self._vendor_stop_followers[mutation] -= 1
                if self._vendor_stop_followers[mutation] == 0:
                    del self._vendor_stop_followers[mutation]

    # Retain only a digest of a mutating RPC, never its possibly secret proprietary body.
    def mutation_intent(self, origin: str, action: str, payload: dict[str, Any]) -> str:
        digest = fingerprint(payload)
        pending = self.db.execute(
            "SELECT token FROM mutations WHERE origin=? AND action=? AND digest=? AND state!='confirmed'",
            (origin, action, digest),
        ).fetchone()
        if pending:
            raise RecoveryRequiredError("a matching mutation has an unconfirmed outcome")
        count = self.db.execute("SELECT COUNT(*) FROM mutations").fetchone()[0]
        if count >= self.capacity:
            protected = {
                entry["proof"]["attestation"]["mutation_token"]
                for entry in self.get("managed_operator_debt_reconciliations", {}).values()
                if entry.get("completed") is None
                and entry["proof"]["kind"] in ("vendor-write", "vendor-start", "vendor-start-mapping")
            }
            protected.update(self._vendor_stop_followers)
            grant = self.get("vendor_start_grant", {})
            if grant.get("mutation"):
                protected.add(grant["mutation"])
            # One genuine accepted Stop per open session survives routine receipt rotation.
            protected.update(
                row[0]
                for row in self.db.execute(
                    "SELECT min(m.token) FROM mutations m JOIN vendor_command_scope s ON s.mutation=m.token "
                    "JOIN transactions t ON t.local=s.local WHERE t.stop IS NULL AND m.origin='vendor' "
                    "AND m.action='RemoteStopTransaction' AND s.wire_result='Accepted' GROUP BY t.local"
                )
            )
            if self.db.execute("SELECT 1 FROM sqlite_master WHERE name='managed_requests'").fetchone():
                protected.update(
                    row[0]
                    for row in self.db.execute(
                        "SELECT a.value FROM managed_requests r, "
                        "json_each(r.result,'$._session_stop.vendor_attempts') a "
                        "WHERE r.action='stop_session' AND r.state IN ('running','uncertain')"
                    )
                )
            removable = [
                row[0]
                for row in self.db.execute("SELECT token FROM mutations WHERE state='confirmed' ORDER BY rowid")
                if row[0] not in protected
            ][: count - self.capacity + 1]
            self.db.executemany("DELETE FROM mutations WHERE token=?", ((token,) for token in removable))
            if self.db.execute("SELECT COUNT(*) FROM mutations").fetchone()[0] >= self.capacity:
                raise RecoveryRequiredError("mutation receipt capacity reached; uncertain writes were retained")
        token = uuid.uuid4().hex
        self.db.execute("INSERT INTO mutations VALUES(?,?,?,?,?)", (token, origin, action, digest, "pending"))
        return token

    # A changed body must not bypass uncertainty about an earlier write to the same remote device.
    def require_vendor_writes_reconciled(self) -> None:
        if self.outcomes.vendor_evidence().unfinished:
            raise RecoveryRequiredError("an earlier vendor write requires explicit reconciliation")

    # Confirm only an actual peer response; uncertain writes are never automatically replayed after restart.
    def mutation_finished(self, token: str, confirmed: bool) -> None:
        self.db.execute(
            "UPDATE mutations SET state=? WHERE token=?", ("confirmed" if confirmed else "uncertain", token)
        )

    # Save exact request and channel correlation with the mutation's existing write-ahead transaction.
    def bind_vendor_command(
        self,
        token: str,
        *,
        request: str,
        vendor_epoch: int,
        boot: str | None,
        wire: str,
        local: int | None,
        profile: int | None,
        new_profile: bool = False,
    ) -> None:
        self.db.execute(
            "INSERT INTO vendor_command_scope VALUES(?,?,?,?,?,?,?,?)",
            (
                token,
                request,
                vendor_epoch,
                boot,
                wire,
                local,
                profile,
                "prepared_new_profile" if new_profile else "prepared",
            ),
        )

    # Record a classified wire response without storing raw messages or claiming lifecycle closure.
    def record_vendor_result(self, token: str, result: str) -> None:
        self.db.execute("UPDATE vendor_command_scope SET wire_result=? WHERE mutation=?", (result, token))

    # An explicit operator decision can release a quarantined digest after independently checking the peer.
    def reconcile_mutation(self, token: str) -> None:
        with nullcontext() if self.db.in_transaction else self.atomic():
            row = self.db.execute("SELECT state FROM mutations WHERE token=?", (token,)).fetchone()
            if row is None:
                raise ConflictError("unknown mutation intent")
            self.mutation_finished(token, True)
            self.outcomes.clear_vendor_marker(token)

    # Return a previous critical response, rejecting a changed body under the same CALL id.
    def receipt(self, token: str, action: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        row = self.db.execute("SELECT * FROM receipts WHERE token=?", (token,)).fetchone()
        if row is None:
            return None
        if row["action"] != action or row["digest"] != fingerprint(payload):
            raise ConflictError("CALL id was reused with different transaction data")
        value: dict[str, Any] = json.loads(row["response"])
        if not isinstance(value, dict):
            raise RecoveryRequiredError("invalid durable receipt")
        return value

    # Save the critical reply in the same commit as its transaction and cloud event.
    def remember(self, token: str, action: str, payload: dict[str, Any], answer: dict[str, Any]) -> None:
        self.db.execute("INSERT INTO receipts VALUES(?,?,?,?)", (token, action, fingerprint(payload), encoded(answer)))

    # Historical replays retain their accepted fact even after a short-lived authorisation grant expires.
    def known_start(self, payload: dict[str, Any]) -> bool:
        return self.db.execute("SELECT 1 FROM transactions WHERE start=?", (encoded(payload),)).fetchone() is not None

    # Accept a start exactly once locally, including a retry sent under a fresh CALL id.
    def start(
        self,
        token: str,
        payload: dict[str, Any],
        accepted: Callable[[int], None] | None = None,
        info: dict[str, Any] | None = None,
        *,
        owner_authorized: bool = False,
    ) -> dict[str, Any]:
        created_owner_schema = False
        with self.atomic():
            cached = self.receipt(token, "StartTransaction", payload)
            if cached is not None:
                return cached
            previous = self.db.execute(
                "SELECT local,start_info FROM transactions WHERE start=?", (encoded(payload),)
            ).fetchone()
            if previous:
                local = int(previous[0])
                info = json.loads(previous[1]) if previous[1] is not None else {"status": "Accepted"}
            else:
                if self.active(int(payload["connectorId"])) is not None:
                    raise ConflictError("connector already has an unresolved transaction")
                self.require_allocation()
                counter = self.get("next_transaction", 1000)
                if type(counter) is not int or not 1000 <= counter < 2**31 - 1:
                    raise RecoveryRequiredError("transaction counter is invalid or exhausted")
                local = counter + 1
                if local >= 2**31:
                    raise RecoveryRequiredError("transaction counter exhausted")
                self.put("next_transaction", local)
                self.db.execute(
                    "INSERT INTO transactions(local,connector,start,live,start_info) VALUES(?,?,?,0,?)",
                    (local, payload["connectorId"], encoded(payload), encoded(info or {"status": "Accepted"})),
                )
                if owner_authorized:
                    if not self._owner_schema:
                        self._create_owner_schema()
                        created_owner_schema = True
                    self.db.execute("INSERT INTO owner_sessions(local) VALUES(?)", (local,))
                else:
                    self.enqueue("StartTransaction", payload, local)
                if accepted is not None:
                    accepted(local)
            answer = {"transactionId": local, "idTagInfo": info or {"status": "Accepted"}}
            self.remember(token, "StartTransaction", payload, answer)
        if created_owner_schema:
            self._owner_schema = True
        return answer

    # Retain one rejected report for the exact open session, even if the charger never retries it.
    def record_malformed_stop(self, local: int, payload: dict[str, Any], reason: str) -> None:
        if type(local) is not int or type(payload.get("transactionId")) is not int or payload["transactionId"] != local:
            return
        with self.atomic():
            row = self.db.execute(
                "SELECT start FROM transactions WHERE local=? AND connector=1 AND stop IS NULL", (local,)
            ).fetchone()
            if row is not None and self.malformed_stop(local) is None:
                self.put(
                    f"malformed_stop:{local}",
                    {"report": payload, "start": fingerprint(json.loads(row[0])), "reason": reason, "recovered": False},
                )

    # An incomplete or unrelated saved report cannot authorize recovery.
    def malformed_stop(self, local: int) -> dict[str, Any] | None:
        record = self.get(f"malformed_stop:{local}")
        if (
            not isinstance(record, dict)
            or not isinstance(report := record.get("report"), dict)
            or type(report.get("transactionId")) is not int
            or report["transactionId"] != local
            or not isinstance(record.get("start"), str)
            or not isinstance(record.get("reason"), str)
            or type(record.get("recovered")) is not bool
        ):
            return None
        return record

    # Attach the original rejected report or matching corrected facts to the saved local outcome.
    def acknowledge_recovered_stop(self, token: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        local = payload.get("transactionId")
        if type(local) is not int or (record := self.malformed_stop(local)) is None or record["recovered"] is not True:
            return None
        with self.atomic():
            row = self.db.execute("SELECT start,stop,stop_info FROM transactions WHERE local=?", (local,)).fetchone()
            if row is None or row["stop"] is None or record["start"] != fingerprint(json.loads(row["start"])):
                return None
            stop = json.loads(row["stop"])
            if record.get("stop") != fingerprint(stop) or (
                fingerprint(payload) != fingerprint(record["report"]) and not _same_recovered_stop(payload, stop)
            ):
                return None
            cached = self.receipt(token, "StopTransaction", payload)
            if cached is not None:
                return cached
            answer: dict[str, Any] = json.loads(row["stop_info"] or "{}")
            self.remember(token, "StopTransaction", payload, answer)
            return answer

    # Query only retained Stop deliveries and their indexed, per-session evidence.
    def pending_recovered_cloud_stop(self) -> bool:
        return (
            self.db.execute(
                "SELECT 1 FROM outbox o JOIN meta m ON m.key='malformed_stop:' || o.local "
                "WHERE o.action='StopTransaction' AND json_type(m.value,'$.recovered')='true' LIMIT 1"
            ).fetchone()
            is not None
        )

    # Accept a stop once without ever clearing some other session on the connector.
    def stop(
        self,
        token: str,
        payload: dict[str, Any],
        closed: Callable[[int], None] | None = None,
        info: dict[str, Any] | None = None,
        *,
        recovered_native: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self.atomic():
            cached = self.receipt(token, "StopTransaction", payload)
            if cached is not None:
                return cached
            local = payload["transactionId"]
            row = self.db.execute("SELECT stop,start,stop_info FROM transactions WHERE local=?", (local,)).fetchone()
            if row is None:
                raise ConflictError("stop names an unknown transaction")
            start = json.loads(row["start"])
            if payload["meterStop"] < start["meterStart"]:
                raise StopMeterRegressionError("stop meter precedes its accepted start")
            if row[0] is not None and row[0] != encoded(payload):
                raise ConflictError("stop contradicts a previously accepted stop")
            if recovered_native is not None:
                recovery = self.malformed_stop(local)
                if (
                    row[0] is not None
                    or recovery is None
                    or recovery["recovered"]
                    or recovery["start"] != fingerprint(start)
                    or not _record_supports_recovered_stop(recovered_native, payload)
                ):
                    raise ConflictError("native Stop recovery no longer owns the exact open transaction")
                self.put(
                    f"malformed_stop:{local}",
                    {**recovery, "recovered": True, "native": recovered_native, "stop": fingerprint(payload)},
                )
            if row[0] is None:
                self.db.execute(
                    "UPDATE transactions SET stop=?,live=0,stop_info=? WHERE local=?",
                    (encoded(payload), encoded(info or {}), local),
                )
                if datetime.fromisoformat(payload["timestamp"].replace("Z", "+00:00")) < datetime.fromisoformat(
                    start["timestamp"].replace("Z", "+00:00")
                ):
                    self.db.execute(
                        "INSERT INTO transaction_clock_discontinuities VALUES(?,?,?,?)",
                        (local, start["timestamp"], payload["timestamp"], time.time()),
                    )
                if not self.is_owner_session(local):
                    self.enqueue("StopTransaction", payload, local, _reserved_stop=True)
                profiles = self.get("vendor_profiles", {})
                transactions = self.get("vendor_profile_transactions", {})
                retired = [key for key, value in transactions.items() if value == local]
                for key in retired:
                    profiles.pop(key, None)
                    transactions.pop(key, None)
                self.put("vendor_profiles", profiles)
                self.put("vendor_profile_transactions", transactions)
                if closed is not None:
                    closed(local)
                if recovered_native is None:
                    self.db.execute("DELETE FROM meta WHERE key=?", (f"malformed_stop:{local}",))
            answer = (info or {}) if row[0] is None else json.loads(row[2] or "{}")
            self.remember(token, "StopTransaction", payload, answer)
            return answer

    # Look up an open transaction; restored rows remain unconfirmed observations.
    def active(self, connector: int = 1) -> int | None:
        row = self.db.execute(
            "SELECT local FROM transactions WHERE connector=? AND stop IS NULL", (connector,)
        ).fetchone()
        return int(row[0]) if row else None

    # A local owner session has no vendor ID because none was requested.
    def is_owner_session(self, local: int | None) -> bool:
        return (
            type(local) is int
            and self._has_owner_schema()
            and self.db.execute("SELECT 1 FROM owner_sessions WHERE local=?", (local,)).fetchone() is not None
        )

    # One read snapshot covers the recent sessions and their owner and cloud delivery evidence.
    def recent_sessions(self) -> sqlite3.Cursor:
        owner = "r.local IN (SELECT local FROM owner_sessions)" if self._has_owner_schema() else "0"
        return self.db.execute(
            "WITH recent AS (SELECT local,start,stop,vendor FROM transactions ORDER BY local DESC LIMIT 20) "
            f"SELECT r.start,r.stop,{owner} AS local_only, "
            "r.vendor IS NOT NULL AND r.local NOT IN ("
            "  SELECT local FROM outbox WHERE action IN ('StartTransaction','StopTransaction') "
            "  AND local IN (SELECT local FROM recent)"
            ") AS cloud_acknowledged FROM recent r ORDER BY r.local DESC"
        )

    # The optional schema never enters SQL compiled for a journal without owner sessions.
    def _unmapped_cloud_predicate(self) -> str:
        if self._has_owner_schema():
            return "vendor IS NULL AND local NOT IN (SELECT local FROM owner_sessions)"
        return "vendor IS NULL"

    # Reconciliation tools inspect only transactions that can have a vendor mapping.
    def unmapped_cloud_sessions(self, *, after_local: int | None = None) -> sqlite3.Cursor:
        return self.db.execute(
            "SELECT local,start,stop FROM transactions WHERE "
            f"{self._unmapped_cloud_predicate()} AND (? IS NULL OR local>?)",
            (after_local, after_local),
        )

    # Open ledger rows still require settlement. Only cloud-bound sessions need a mapping.
    def has_unsettled_sessions(self, *, continuing_local: int | None = None) -> bool:
        row = self.db.execute(
            "SELECT 1 FROM transactions WHERE (stop IS NULL AND local IS NOT ?) "
            f"OR ({self._unmapped_cloud_predicate()}) LIMIT 1",
            (continuing_local,),
        ).fetchone()
        return row is not None

    # Only the latest mapped Stop can explain a native report that still carries a closed session's ID.
    def latest_mapped_stop(self, local: int | None) -> bool:
        return type(local) is int and self.latest_mapped_stop_id() == local

    # Identify the most recent completed and mapped connector lifecycle without skipping a newer row.
    def latest_mapped_stop_id(self) -> int | None:
        row = self.db.execute(
            "SELECT local FROM ("
            "SELECT local, stop, vendor FROM transactions WHERE connector=1 ORDER BY local DESC LIMIT 1"
            ") WHERE stop IS NOT NULL AND vendor IS NOT NULL"
        ).fetchone()
        return int(row[0]) if row is not None else None

    # A closed owner session can explain a lagging native ID only until the next connector lifecycle.
    def latest_owner_stop_id(self) -> int | None:
        if not self._has_owner_schema():
            return None
        row = self.db.execute(
            "SELECT latest.local FROM ("
            "SELECT local, stop, vendor FROM transactions WHERE connector=1 ORDER BY local DESC LIMIT 1"
            ") AS latest JOIN owner_sessions USING(local) WHERE latest.stop IS NOT NULL AND latest.vendor IS NULL"
        ).fetchone()
        return int(row[0]) if row is not None else None

    # A complete Start and Stop advances the allocation even when the connector is idle again.
    def lifecycle_position(self) -> tuple[int, int | None]:
        return self.get("next_transaction", 1000), self.active()

    # Translate a known local transaction without guessing from connector number.
    def vendor_id(self, local: int) -> int | None:
        row = self.db.execute("SELECT vendor FROM transactions WHERE local=?", (local,)).fetchone()
        return int(row[0]) if row and row[0] is not None else None

    # Translate a cloud transaction only while its corresponding local session is still open.
    def local_id(self, vendor: int) -> int | None:
        row = self.db.execute("SELECT local FROM transactions WHERE vendor=? AND stop IS NULL", (vendor,)).fetchone()
        return int(row[0]) if row else None

    # Read-only historical queries may name a completed session; controls still use active-only local_id.
    def historical_local_id(self, vendor: int) -> int | None:
        rows = self.db.execute("SELECT local FROM transactions WHERE vendor=? LIMIT 2", (vendor,)).fetchall()
        return int(rows[0][0]) if len(rows) == 1 else None

    # Peek rather than delete: a process death must not remove an unacknowledged event.
    def next_delivery(self) -> Delivery | None:
        row = self.db.execute("SELECT * FROM outbox ORDER BY seq LIMIT 1").fetchone()
        if row is None:
            return None
        if self.is_owner_session(row["local"]):
            raise RecoveryRequiredError("owner-authorized session appeared in vendor delivery")
        return Delivery(row["token"], row["action"], json.loads(row["payload"]), row["local"], row["state"])

    # Record possible delivery before putting a Start onto the wire.
    def mark_sent(self, item: Delivery) -> None:
        self.db.execute("UPDATE outbox SET state='inflight' WHERE token=?", (item.token,))

    # A correlated rejection terminates only a routine report; lifecycle events retain their quarantine.
    def reject_observation(self, item: Delivery, code: str | None, *, legacy: bool = False) -> None:
        if item.action not in (
            "StatusNotification",
            "MeterValues",
            "FirmwareStatusNotification",
            "DiagnosticsStatusNotification",
        ):
            raise RecoveryRequiredError("a lifecycle event cannot be discarded as a routine report")
        with self.atomic():
            current = self.next_delivery()
            expected = "rejected" if legacy else "inflight"
            if (
                current is None
                or current.token != item.token
                or current.action != item.action
                or current.payload != item.payload
                or current.transaction != item.transaction
                or current.state != expected
                or legacy != (code is None)
            ):
                raise RecoveryRequiredError("routine rejection no longer identifies the exact delivery head")
            # Previously saved JSON can contain diagnostic text that SQLite TEXT cannot represent.
            # Keep the exact report identity and a bounded fingerprint of unusable or oversized codes.
            if code is not None:
                try:
                    usable = len(code.encode("utf-8")) <= 256
                except UnicodeEncodeError:
                    usable = False
                if not usable:
                    code = "sha256:" + fingerprint(code)
            self.db.execute(
                "INSERT INTO rejected_observations VALUES(?,?,?,?,?,?,?)",
                (item.token, item.action, fingerprint(item.payload), item.transaction, code, expected, time.time()),
            )
            # Routine wire replies rotate independently of the records used by operator recovery proofs.
            if not legacy:
                vendor = (
                    self.vendor_id(item.transaction)
                    if item.action == "MeterValues"
                    and type(item.transaction) is int
                    and item.payload.get("transactionId") == item.transaction
                    else None
                )
                if vendor is not None:
                    self.db.execute(
                        "INSERT INTO rejected_meter_payloads VALUES(?,?,?)", (item.token, vendor, encoded(item.payload))
                    )
                    self.db.execute(
                        "DELETE FROM rejected_meter_payloads WHERE token IN("
                        "SELECT token FROM rejected_meter_payloads JOIN rejected_observations USING(token) "
                        "ORDER BY rejected_observations.rowid DESC LIMIT -1 OFFSET ?)",
                        (min(self.capacity, REJECTED_METER_CAPACITY),),
                    )
                self.db.execute(
                    "DELETE FROM rejected_observations WHERE prior_state='inflight' AND rowid<=(SELECT rowid "
                    "FROM rejected_observations WHERE prior_state='inflight' ORDER BY rowid DESC LIMIT 1 OFFSET ?)",
                    (self.capacity,),
                )
            self.db.execute("DELETE FROM outbox WHERE token=?", (item.token,))

    # Commit the cloud acknowledgement and its transaction mapping atomically.
    def acknowledge(
        self,
        item: Delivery,
        result: dict[str, Any],
        acknowledged: Callable[[], None] | None = None,
        *,
        allow_denied: bool = False,
    ) -> None:
        with self.atomic():
            self.acknowledge_in_transaction(item, result, acknowledged, allow_denied=allow_denied)

    # A matching answer may retire only the fault that this exact unanswered command or report caused.
    def retire_reply_fault(self, evidence_key: str, identity: str) -> None:
        fault = self.fault.read({})
        if (
            fault.get("classification") == "owner_control_or_delivery_uncertain"
            and fault.get(evidence_key) == identity
            and self.phase.read().supervised
        ):
            self.phase.restrict(self.control.read().values)
            self.fault.clear()
            if evidence_key == "forwarded_timeout":
                self._recover_delivery_fault()

    # The exclusive caller must already own one transaction for a compound independently attested resolution.
    def acknowledge_in_transaction(
        self,
        item: Delivery,
        result: dict[str, Any],
        acknowledged: Callable[[], None] | None = None,
        *,
        allow_denied: bool = False,
    ) -> None:
        if not self.db.in_transaction:
            raise RecoveryRequiredError("compound acknowledgement requires an existing journal transaction")
        if item.action == "StartTransaction":
            if item.transaction is None:
                raise RecoveryRequiredError("start is missing its local transaction")
            if self.is_owner_session(item.transaction):
                raise RecoveryRequiredError("owner-authorized session cannot acquire a vendor mapping")
            vendor = result.get("transactionId")
            if (
                type(vendor) is not int
                or not 0 <= vendor < 2**31
                or not isinstance(result.get("idTagInfo"), dict)
                or result["idTagInfo"].get("status")
                not in (
                    ("Accepted", "Blocked", "Expired", "Invalid", "ConcurrentTx") if allow_denied else ("Accepted",)
                )
            ):
                raise RecoveryRequiredError("cloud did not accept the local transaction")
            old = self.vendor_id(int(item.transaction))
            if old is not None and old != vendor:
                raise ConflictError("cloud attempted to change a transaction mapping")
            if self.db.execute(
                "SELECT 1 FROM transactions t WHERE vendor=? AND local!=? AND "
                "(stop IS NULL OR EXISTS(SELECT 1 FROM outbox o WHERE o.local=t.local)) LIMIT 1",
                (vendor, item.transaction),
            ).fetchone():
                raise ConflictError("cloud transaction still belongs to another undelivered local lifecycle")
            try:
                self.db.execute("UPDATE transactions SET vendor=? WHERE local=?", (vendor, item.transaction))
            except sqlite3.IntegrityError as error:
                if getattr(error, "sqlite_errorcode", None) != sqlite3.SQLITE_CONSTRAINT_UNIQUE:
                    raise
                raise ConflictError("cloud transaction already belongs to another local session") from error
            from .managed_start_delivery import retire_start_retry

            retire_start_retry(self, item.token, item.transaction, fingerprint(item.payload))
        if acknowledged is not None:
            acknowledged()
        self.db.execute("DELETE FROM outbox WHERE token=?", (item.token,))

    # Explicitly reconcile a cloud Start with an independently established vendor id.
    def reconcile_start(self, local: int, vendor: int, acknowledged: Callable[[], None] | None = None) -> None:
        if type(local) is not int or type(vendor) is not int or min(local, vendor) < 0:
            raise ConflictError("invalid reconciliation ids")
        row = self.db.execute("SELECT * FROM outbox WHERE local=? AND action='StartTransaction'", (local,)).fetchone()
        if row is None or row["state"] not in ("ambiguous", "inflight", "rejected"):
            raise ConflictError("transaction is not awaiting explicit reconciliation")
        item = Delivery(row["token"], row["action"], json.loads(row["payload"]), local, row["state"])
        self.acknowledge(item, {"transactionId": vendor, "idTagInfo": {"status": "Accepted"}}, acknowledged)
