# Modified for the standalone iCS proxy repository.
"""Bounded optional Start observations and a read-only projection of the private journal."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import queue
import re
import shutil
import sqlite3
import stat
import struct
import tempfile
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

from ics_proxy_core.engine.ics import unique_object
from ics_proxy_core.engine.incident_observation import IncidentObservation
from ics_proxy_core.engine.managed_intent import OWNER_PAUSE, decode_intent, decode_pause_claim
from ics_proxy_core.engine.security import SecurityError
from ics_proxy_core.engine.trial_config import private_json, read_file

MAX_EVENT_BYTES = 64 * 1024
MAX_REPORT_EVENTS = 24
UNKNOWN = "unknown"
STAGES = ("prepared", "issued", "accepted", "rejected", "unsent", "reconciled")
DELIVERY_STATES = {state.encode(): state for state in ("queued", "inflight", "ambiguous", "rejected")}
# Project only known states so an unreadable value cannot mask the request's identity.
MANAGED_REQUEST_STATE = "CASE WHEN state IN ('accepted','running','uncertain','completed','failed') THEN state END"


# Accept only the engine's exact random UUID/ticket shape.
def identifier(value: object) -> str | None:
    return value if isinstance(value, str) and re.fullmatch(r"[a-f0-9]{32}", value) else None


# Correlate local records without publishing the original request or control ticket.
def reference(value: object) -> str | None:
    original = identifier(value)
    return hashlib.sha256(original.encode("ascii")).hexdigest()[:32] if original else None


# Invalid or unavailable intent stays unknown rather than turning into a new Pause.
def intent_fields(value: object) -> dict[str, Any] | None:
    try:
        intent = decode_intent(value)
    except SecurityError:
        return None
    return {"mode": intent.mode, "revision": intent.revision}


class IncidentRecorder:
    """The controller can enqueue facts without sharing a database or waiting for optional disk writes."""

    # Use a dedicated bounded writer so a stalled destination cannot delay the owner or service shutdown.
    def __init__(self, path: Path, append: Callable[[Path, dict[str, Any]], None]) -> None:
        self.path, self.append = path, append
        self.run = uuid.uuid4().hex
        self.sequence = 0
        self.pending: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=32)
        self.closed = threading.Event()
        threading.Thread(target=self.write, name="ics-incident-observations", daemon=True).start()
        self.enqueue({"event": "process_started"})

    # Only typed, allowlisted fields enter the queue. A gap after a dropped record is visible in the sequence.
    def observe(self, observation: IncidentObservation) -> None:
        request, ticket = reference(observation.request), reference(observation.ticket)
        if request is None or ticket is None or self.closed.is_set():
            return
        intent = observation.intent
        self.enqueue(
            {
                "event": observation.kind,
                "request": request,
                "ticket": ticket,
                "intent": {"mode": intent.mode, "revision": intent.revision} if intent is not None else None,
                "pause_ticket": reference(observation.pause_ticket),
                "reply": observation.reply,
            }
        )

    # Number observations when they happen, even when the writer cannot retain one.
    def enqueue(self, record: dict[str, Any]) -> None:
        self.sequence += 1
        try:
            self.pending.put_nowait({**record, "run": self.run, "sequence": self.sequence, "at": time.time()})
        except queue.Full:
            pass

    # Drain in observation order without coupling optional file errors to the charger task.
    def write(self) -> None:
        while not self.closed.is_set() or not self.pending.empty():
            try:
                record = self.pending.get(timeout=0.1)
            except queue.Empty:
                continue
            try:
                self.append(self.path, record)
            except OSError, SecurityError:
                continue

    # Pending optional observations can be lost on termination; the journal remains the committed source.
    def close(self) -> None:
        self.closed.set()


# A malformed or truncated optional record cannot inject arbitrary fields into an export.
def event_fields(raw: bytes) -> dict[str, Any] | None:
    if len(raw) > 1024:
        return None
    try:
        row = json.loads(raw)
    except ValueError, UnicodeError, RecursionError:
        return None
    if not isinstance(row, dict):
        return None
    run = identifier(row.get("run"))
    sequence, at, event = (row.get(key) for key in ("sequence", "at", "event"))
    if not run or type(sequence) is not int or not 0 < sequence < 2**53:
        return None
    if type(at) not in (int, float) or not 0 < at < 2**53:
        return None
    common = {"run": run, "sequence": sequence, "at": at, "event": event}
    if event == "process_started":
        return common
    request, ticket = (identifier(row.get(key)) for key in ("request", "ticket"))
    reply = row.get("reply")
    if (
        not request
        or not ticket
        or event not in ("start_sent", "start_reply", "pause_committed")
        or (event == "start_reply" and reply not in ("accepted", "rejected", "call_error", "other"))
        or (event != "start_reply" and reply is not None)
    ):
        return None
    return {
        **common,
        "request": request,
        "ticket": ticket,
        "intent": intent_fields(row.get("intent")),
        "pause_ticket": identifier(row.get("pause_ticket")),
        "reply": reply,
    }


# Read at most two bounded generations and ignore incomplete appends and repeated records during rotation.
def observations(path: Path) -> list[dict[str, Any]]:
    events: deque[dict[str, Any]] = deque(maxlen=256)
    seen: set[tuple[str, int]] = set()
    for candidate in (path.with_suffix(".jsonl.1"), path):
        try:
            body = read_file(candidate, maximum=MAX_EVENT_BYTES + 1024)
        except SecurityError:
            continue
        for line in body.splitlines(keepends=True):
            parsed = event_fields(line) if line.endswith(b"\n") else None
            if parsed is not None:
                key = parsed["run"], parsed["sequence"]
                if key not in seen:
                    seen.add(key)
                    events.append(parsed)
    return list(events)


# Decode each optional object independently. Keep SQLite out of UTF-8 decoding of JSON payloads.
def object_fields(value: object) -> dict[str, Any]:
    try:
        parsed = json.loads(value, object_pairs_hook=unique_object) if isinstance(value, (str, bytes)) else None
    except ValueError, RecursionError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


# An unavailable projection is distinct from a successful read with no matching rows.
def evidence_rows(db: sqlite3.Connection, sql: str, parameters: tuple[Any, ...] = ()) -> list[tuple[Any, ...]] | None:
    try:
        return db.execute(sql, parameters).fetchall()
    except sqlite3.Error, UnicodeError:
        return None


# Identify which optional journal projections the snapshot can supply.
def journal_tables(db: sqlite3.Connection) -> set[str]:
    return {name for (name,) in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}


# Read small named metadata values without returning opaque payloads or entire journal rows.
def metadata(db: sqlite3.Connection, key: str) -> dict[str, Any]:
    rows = evidence_rows(db, "SELECT CAST(value AS BLOB) FROM meta WHERE key=? AND length(value)<=8192", (key,))
    return object_fields(rows[0][0]) if rows else {}


# Select a retained local Start by its exact management UUID, preserving unrelated historical receipts.
def retained_start(db: sqlite3.Connection, tables: set[str]) -> tuple[str | None, dict[str, Any] | None]:
    if "managed_requests" not in tables:
        return None, None
    rows = evidence_rows(
        db,
        f"SELECT id,action,revision,{MANAGED_REQUEST_STATE} FROM managed_requests "
        "WHERE action IN ('start','start_test') ORDER BY rowid DESC LIMIT 1",
    )
    if not rows:
        return None, None
    row = rows[0]
    if (raw := identifier(row[0])) is None or type(row[2]) is not int or not 0 <= row[2] < 2**53:
        return None, None
    state = row[3] or UNKNOWN
    return raw, {"request": reference(raw), "action": row[1], "revision": row[2], "state": state}


# Receipt-bound lifecycle and delivery remain readable independently of either source's schema.
def lifecycle_fields(db: sqlite3.Connection, tables: set[str], local: object) -> tuple[str, str, list[dict[str, Any]]]:
    if local is None:
        return "unbound", UNKNOWN, []
    if type(local) is not int or not 0 < local < 2**63:
        return UNKNOWN, UNKNOWN, []
    delivery = pending_delivery_fields(db, tables, local)
    if "transactions" not in tables:
        return UNKNOWN, UNKNOWN, delivery
    closure = evidence_rows(db, "SELECT stop IS NOT NULL FROM transactions WHERE local=?", (local,))
    cloud = evidence_rows(db, "SELECT vendor IS NOT NULL FROM transactions WHERE local=?", (local,))
    lifecycle = ("closed" if closure[0][0] else "open") if closure else UNKNOWN
    mapping = ("recorded" if cloud[0][0] else "unmapped") if cloud else UNKNOWN
    return lifecycle, mapping, delivery


# Preserve queued delivery when the optional reply table is missing or unreadable.
def pending_delivery_fields(db: sqlite3.Connection, tables: set[str], local: int) -> list[dict[str, Any]]:
    if "outbox" not in tables:
        return []
    fields = "SELECT o.action,CAST(o.state AS BLOB)"
    queued = (
        "FROM outbox o WHERE o.local=? AND o.action IN ('StartTransaction','StopTransaction') ORDER BY o.seq LIMIT 4"
    )
    rows = None
    if "delivery_replies" in tables:
        rows = evidence_rows(
            db,
            f"{fields},EXISTS(SELECT 1 FROM delivery_replies r WHERE r.token=o.token "
            f"AND r.action=o.action AND r.payload=o.payload AND r.local=o.local) {queued}",
            (local,),
        )
    if rows is None:
        rows = evidence_rows(db, f"{fields},0 {queued}", (local,))
    return [
        {
            "event": action,
            "state": DELIVERY_STATES.get(state, UNKNOWN),
            "reply_saved": bool(reply_saved),
        }
        for action, state, reply_saved in rows or ()
    ]


# A checkpoint contains only the definite reply to an actual charger call.
def retained_start_reply(
    db: sqlite3.Connection, request: str, ticket: str, pending_wire: tuple[str, str | None] | None
) -> str:
    prefix = "retained_transaction_reply_owner:"
    keys = (
        ((prefix + pending_wire[0],),)
        if pending_wire is not None
        else evidence_rows(
            db, "SELECT key FROM meta WHERE key GLOB ? AND length(key)=?", (prefix + "*", len(prefix) + 34)
        )
    )
    result = UNKNOWN
    for (key,) in keys or ():
        wire = key[len(prefix) :]
        if not re.fullmatch(r"l-[a-f0-9]{32}", wire):
            continue
        saved = metadata(db, key)
        boot, reply = saved.get("boot"), saved.get("reply")
        if (
            saved.keys() != {"wire", "request", "ticket", "boot", "action", "local", "limit_a", "reply"}
            or (saved["wire"], saved["request"], saved["ticket"], saved["action"])
            != (wire, request, ticket, "RemoteStartTransaction")
            or saved["local"] is not None
            or saved["limit_a"] is not None
            or (boot is not None and identifier(boot) is None)
            or reply not in ("Accepted", "Rejected")
        ):
            continue
        if pending_wire is not None:
            if boot != pending_wire[1]:
                continue
        elif evidence_rows(db, "SELECT 1 FROM owner_command_wires WHERE wire=?", (wire,)) != []:
            # A checkpoint alone cannot displace a different or unreadable durable call.
            continue
        if result != UNKNOWN:
            return UNKNOWN
        result = reply.lower()
    return result


# Read the exact saved wire receipt, with the completed Start stage available on older journals.
def saved_start_reply(db: sqlite3.Connection, tables: set[str], request: str, ticket: str, stage: str) -> str:
    if stage in ("accepted", "rejected"):
        return stage
    if "owner_command_wires" not in tables:
        return UNKNOWN
    rows = evidence_rows(
        db,
        "SELECT wire,boot,local,limit_a,reply FROM owner_command_wires "
        "WHERE request=? AND ticket=? AND action='RemoteStartTransaction' LIMIT 2",
        (request, ticket),
    )
    if rows is None or len(rows) > 1:
        return UNKNOWN
    pending_wire = None
    if rows:
        wire, boot, local, limit, reply = rows[0]
        if (
            not isinstance(wire, str)
            or not re.fullmatch(r"(?:l-)?[a-f0-9]{32}", wire)
            or (boot is not None and identifier(boot) is None)
            or local is not None
            or limit is not None
        ):
            return UNKNOWN
        if reply is not None:
            return {
                "Accepted": "accepted",
                "Rejected": "rejected",
                "error": "call_error",
                "other": "other",
                "NotSupported": "other",
                "Unknown": "other",
            }.get(reply, UNKNOWN)
        pending_wire = wire, boot
    return retained_start_reply(db, request, ticket, pending_wire) if stage in ("issued", "reconciled") else UNKNOWN


# Confirm that the file or directory still has the identity and contents observed before copying.
def same_snapshot_version(before: os.stat_result, current: os.stat_result) -> bool:
    return os.path.samestat(before, current) and before.st_ctime_ns == current.st_ctime_ns


# Journal sidecars and ownership apply to one name, so copies require private files with one link.
def private_snapshot_file(info: os.stat_result) -> bool:
    return stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.getuid() and not info.st_mode & 0o077


# Probe the existing owner lock without creating it or keeping it across any copy.
def journal_owner_active(path: Path) -> bool:
    try:
        descriptor = os.open(str(path) + ".lock", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return False
    with os.fdopen(descriptor, "rb") as lock:
        if not private_snapshot_file(os.fstat(descriptor)):
            raise ValueError("incident requires a private regular journal lock")
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


# Read the two SQLite WAL-index headers as data so SQLite cannot update the source shared memory.
def read_wal_index(path: Path) -> bytes:
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb", buffering=0) as index:
        if not private_snapshot_file(os.fstat(descriptor)):
            raise ValueError("incident requires a private regular WAL index")
        return index.read(96)


# The active writer can put a complete commit frame in the WAL before publishing it in the index.
def restrict_live_wal(index: bytes, copied_wal: Path) -> bool:
    header = index[:48]
    if len(index) != 96 or header != index[48:] or header[12] != 1:
        return False
    version = struct.unpack_from("=I", header)[0]
    if version != 3_007_000:
        return False
    first = second = 0
    for word1, word2 in struct.iter_unpack("=II", header[:40]):
        first = (first + word1 + second) & 0xFFFFFFFF
        second = (second + word2 + first) & 0xFFFFFFFF
    if (first, second) != struct.unpack_from("=II", header, 40):
        return False

    page_size, frames, pages, checksum1, checksum2 = struct.unpack_from("=HIIII", header, 14)
    if frames == 0:
        copied_wal.unlink(missing_ok=True)
        return True
    page_size = 65536 if page_size == 1 else page_size
    if page_size not in (512, 1024, 2048, 4096, 8192, 16384, 32768, 65536) or pages == 0:
        return False

    with copied_wal.open("r+b") as wal:
        wal_header = wal.read(32)
        if len(wal_header) != 32:
            return False
        magic, wal_version, wal_page_size = struct.unpack_from(">III", wal_header)
        if (
            magic not in (0x377F0682, 0x377F0683)
            or magic & 1 != header[13]
            or (wal_version, wal_page_size) != (version, page_size)
            or wal_header[16:24] != header[32:40]
        ):
            return False
        frame_size = 24 + page_size
        published_size = 32 + frames * frame_size
        if os.fstat(wal.fileno()).st_size < published_size:
            return False
        wal.seek(published_size - frame_size)
        frame = wal.read(24)
        if (
            len(frame) != 24
            or int.from_bytes(frame[4:8], "big") != pages
            or frame[8:16] != header[32:40]
            or struct.unpack_from(">II", frame, 16) != (checksum1, checksum2)
        ):
            return False
        wal.truncate(published_size)
    return True


# The original remains untouched even when SQLite reconstructs the WAL index on the private copy.
def copy_snapshot(path: Path, copy: Path) -> bool:
    parent = path.parent.stat()
    active = journal_owner_active(path)
    sidecars = {suffix: Path(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal")}
    present = {suffix for suffix, source in sidecars.items() if os.path.lexists(source)}
    sources = {"": path, **{suffix: source for suffix, source in sidecars.items() if suffix in present}}
    observations = {suffix: source.lstat() for suffix, source in sources.items()}
    if any(not private_snapshot_file(info) for info in observations.values()):
        raise ValueError("incident requires private regular journal files")
    if active and "-journal" in present:
        return False
    index_path = sidecars["-shm"]
    index = read_wal_index(index_path) if active and present & {"-shm", "-wal"} else None
    for suffix, source in sources.items():
        if suffix != "-shm":
            shutil.copyfile(source, Path(str(copy) + suffix))
    copied_wal = Path(str(copy) + "-wal")
    return (
        all(same_snapshot_version(observations[suffix], source.lstat()) for suffix, source in sources.items())
        and same_snapshot_version(parent, path.parent.stat())
        and all(os.path.lexists(source) == (suffix in present) for suffix, source in sidecars.items())
        and journal_owner_active(path) == active
        and (index is None or index == read_wal_index(index_path) and restrict_live_wal(index, copied_wal))
    )


# Read a stable snapshot. SQLite may create a WAL or update its index even when opened with mode=ro.
@contextmanager
def read_journal(path: Path) -> Iterator[sqlite3.Connection]:
    if not private_snapshot_file(path.lstat()):
        raise ValueError("incident requires a private regular journal file")
    for _ in range(3):
        with tempfile.TemporaryDirectory(prefix="ics-incident-") as directory:
            copy = Path(directory) / "journal.sqlite"
            try:
                stable = copy_snapshot(path, copy)
            except FileNotFoundError:
                continue  # A checkpoint can remove sidecars during the copy.
            if not stable:
                continue
            with closing(sqlite3.connect(copy.as_uri() + "?mode=ro", uri=True, timeout=0.1)) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                yield db
                return
    raise ValueError("incident journal changed while being copied")


# Assemble Start facts from the same SQLite read transaction.
def journal_facts(path: Path) -> dict[str, Any]:
    result: dict[str, Any] = {"available": False, "intent": None, "request": None, "start": None}
    try:
        with read_journal(path) as db:
            tables = journal_tables(db)
            intent = intent_fields(metadata(db, "managed_control_intent"))
            claim = decode_pause_claim(metadata(db, OWNER_PAUSE))
            if intent is not None:
                intent["pause_ticket"] = (
                    reference(claim.ticket)
                    if intent["mode"] == "paused" and claim.complete and claim.revision == intent["revision"]
                    else None
                )
            wire = metadata(db, "local_start_receipt")
            owner = metadata(db, "managed_test_charge")
            original, request = retained_start(db, tables)
            if request is not None and original == owner.get("id"):
                current = owner.get("current_a")
                if type(current) in (int, float) and 6 <= current <= 32:
                    request["selected_current_a"] = current
            start = None
            ticket = reference(wire.get("ticket"))
            stage = wire.get("stage")
            if original is not None and wire.get("request_id") == original and ticket and stage in STAGES:
                lifecycle, cloud_mapping, delivery = (
                    lifecycle_fields(db, tables, wire["local"]) if "local" in wire else (UNKNOWN, UNKNOWN, [])
                )
                published = owner.get("start_rpc_accepted") if owner.get("id") == original else None
                start = {
                    "ticket": ticket,
                    "stage": stage,
                    "saved_reply": saved_start_reply(db, tables, original, wire["ticket"], stage),
                    "authority_published": published if type(published) is bool else None,
                    "lifecycle": lifecycle,
                    "cloud_mapping": cloud_mapping,
                    "pending_delivery": delivery,
                }
            return {"available": True, "intent": intent, "request": request, "start": start}
    except OSError, ValueError, sqlite3.Error:
        return result


# Display the previous service sample separately from the current journal and exact wire observations.
def sampled_status(path: Path) -> dict[str, Any] | None:
    try:
        sample = private_json(path)
    except SecurityError:
        return None
    when, state = sample.get("checked_at"), sample.get("state")
    if type(when) not in (int, float) or not 0 < when < 2**53:
        return None
    return {
        "checked_at": when,
        "state": state
        if state
        in (
            "starting",
            "healthy",
            "local_only",
            "degraded",
            "attention",
            "reconciling",
            "pausing",
            "stopping",
            "stopped",
            "waiting_for_cloud",
        )
        else UNKNOWN,
    }


# Correlate only one request/ticket pair and the exact Pause claims associated with it.
def incident_report(journal: Path, event_path: Path) -> dict[str, Any]:
    # Sample observations first so the journal view cannot predate a printed reply.
    records = observations(event_path)
    saved = journal_facts(journal)
    starts = [row for row in records if row["event"] in ("start_sent", "start_reply")]
    request = (saved["request"] or {}).get("request")
    ticket = (saved["start"] or {}).get("ticket")
    if ticket is None:
        observed = next(
            (row for row in reversed(starts) if request is None or row["request"] == request),
            None,
        )
        if observed is not None:
            request, ticket = observed["request"], observed["ticket"]
    wire = [row for row in starts if row["request"] == request and row["ticket"] == ticket]
    pause_tickets = {(saved["intent"] or {}).get("pause_ticket"), *(row["pause_ticket"] for row in wire)}
    processes = [row for row in records if row["event"] == "process_started"]
    relevant_runs = {row["run"] for row in wire}
    relevant_runs.update(row["run"] for row in processes[-2:])
    first = wire[0] if wire else None
    timeline = [
        row
        for row in records
        if row in wire
        or row["event"] == "pause_committed"
        and (
            row["ticket"] in pause_tickets
            or first is not None
            and row["run"] == first["run"]
            and row["sequence"] > first["sequence"]
        )
        or row["event"] == "process_started"
        and row["run"] in relevant_runs
    ]
    if len(timeline) > MAX_REPORT_EVENTS:
        # Retain exact Start and Pause evidence when incidental same-run observations fill the excerpt.
        exact = [
            row
            for row in timeline
            if row in wire or row["event"] == "pause_committed" and row["ticket"] in pause_tickets
        ][-MAX_REPORT_EVENTS:]
        remaining = MAX_REPORT_EVENTS - len(exact)
        context = [row for row in timeline if row not in exact]
        selected = exact + (context[-remaining:] if remaining else [])
        timeline = [row for row in timeline if row in selected]
    if saved["intent"] is not None:
        saved["intent"]["pause_request"] = next(
            (
                row["request"]
                for row in reversed(timeline)
                if row["event"] == "pause_committed"
                and row["ticket"] == saved["intent"]["pause_ticket"]
                and row["intent"] == {key: saved["intent"][key] for key in ("mode", "revision")}
            ),
            None,
        )
    reply = next((row["reply"] for row in reversed(wire) if row["event"] == "start_reply"), UNKNOWN)
    start = saved["start"] or {}
    transport = UNKNOWN
    if any(row["event"] == "start_sent" for row in wire):
        transport = "send_returned"
    elif reply != UNKNOWN or start.get("saved_reply", UNKNOWN) != UNKNOWN:
        transport = "matching_reply"
    waiting = []
    if start.get("lifecycle") == "unbound":
        stage, saved_reply = start.get("stage"), start.get("saved_reply")
        if stage == "accepted" or saved_reply == "accepted":
            waiting.append("start_lifecycle")
        elif stage == "issued" and saved_reply == "rejected":
            waiting.append("saved_start_reply_settlement")
        elif stage == "issued":
            waiting.append("start_outcome_or_lifecycle")
    if start.get("lifecycle") == "open" and (saved["intent"] or {}).get("mode") == "paused":
        waiting.append("session_closure")
    pending = start.get("pending_delivery", ())
    if any(row["reply_saved"] for row in pending):
        waiting.append("saved_cloud_reply_settlement")
    if any(not row["reply_saved"] for row in pending):
        waiting.append("cloud_delivery")
    return {
        "schema_version": 1,
        "journal": saved,
        "wire": {"request": request, "ticket": ticket, "send": transport, "observed_reply": reply},
        "waiting_for_evidence": waiting if start.get("lifecycle", UNKNOWN) != UNKNOWN or pending else None,
        "observations": timeline,
        "sampled_status": sampled_status(journal.with_suffix(".status.json")),
    }
