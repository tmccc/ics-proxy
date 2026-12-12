# Modified for the standalone iCS proxy repository.
"""Bounded optional service reporting, kept separate from required journal and charger operations."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import platform
import threading
from collections import deque
from collections.abc import Callable
from contextlib import nullcontext, suppress
from copy import deepcopy
from pathlib import Path
from typing import Any, BinaryIO

from ics_proxy_core.engine.managed_diagnostics import FAULTS
from ics_proxy_core.engine.managed_view import ReportDetails
from ics_proxy_core.engine.security import SecurityError

_LOGGER = logging.getLogger(__name__)


# Fingerprint the installed public source rather than guessing a deployed commit from an unrelated Git checkout.
def software(root: Path) -> dict[str, Any]:
    try:
        names = sorted((root / "ics_proxy_core").rglob("*.py"))
        names += [
            root / "tools" / name
            for name in (
                "__init__.py",
                "managed_proxy.py",
                "managed_reporting.py",
                "managed_incident.py",
                "managed_stop_incident.py",
                "trial_proxy.py",
            )
        ]
        digest = hashlib.sha256()
        for path in names:
            digest.update(str(path.relative_to(root)).encode() + b"\0" + path.read_bytes() + b"\0")
        source = digest.hexdigest()
    except OSError:
        source = None
    return {"proxy_python": platform.python_version(), "proxy_source_sha256": source}


class Reporting:
    """A small process-local timeline complements the existing rotated transition file across replacements."""

    # No journal or controller is retained; reporting can neither acknowledge work nor acquire charger authority.
    def __init__(self, root: Path) -> None:
        self.software = software(root)
        self.timeline: deque[dict[str, Any]] = deque(maxlen=20)
        self.previous: str | None = None
        self.sequence = 0
        self.pending_events: deque[dict[str, Any]] = deque(maxlen=20)
        self.last_queued_sequence = 0
        self.dropped_events = 0
        self.output_errors = 0

    # Ages and ordinary protocol counters do not create a repeated transition every five-second poll.
    def observe(self, status: dict[str, Any]) -> ReportDetails:
        diagnostic = status["diagnostics"]
        state, fault, phase = status.get("state"), status.get("fault"), status.get("phase")
        transition = {
            "state": state
            if isinstance(state, str)
            and state
            in {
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
            }
            else "other",
            "fault": fault
            if isinstance(fault, str) and fault in FAULTS
            else "other_fault"
            if fault is not None
            else None,
            "phase": phase
            if isinstance(phase, str)
            and phase
            in {
                "active",
                "recovering",
                "blocked",
                "complete",
                "ready",
                "prepared",
                "admitted",
                "rollback",
                "backend_restore_pending",
            }
            else None,
            "desired_control": status.get("desired_control"),
            "control_revision": status.get("control_revision"),
            "blockers": diagnostic.get("blockers", []),
            "recovery": diagnostic.get("recovery"),
            "commands": [
                {k: row.get(k) for k in ("action", "state", "confirmation")}
                for row in diagnostic.get("pending_commands", [])
            ],
            "diagnostics_available": diagnostic.get("available") is True,
        }
        signature = json.dumps(transition, sort_keys=True)
        if signature != self.previous:
            self.sequence += 1
            self.timeline.append({"sequence": self.sequence, "at_epoch": status.get("checked_at"), **transition})
            self.previous = signature
        return ReportDetails(dict(self.software), list(self.timeline), self.output_errors, self.dropped_events)

    # Only the writer advances this cursor. Overlapping snapshots can recover skipped polls until the timeline rolls.
    def _queue_events(self, timeline: list[dict[str, Any]]) -> None:
        for transition in timeline:
            sequence = transition["sequence"]
            if sequence <= self.last_queued_sequence:
                continue
            self.dropped_events += sequence - self.last_queued_sequence - 1
            if len(self.pending_events) == self.pending_events.maxlen:
                self.dropped_events += 1  # The append evicts an event still waiting for the output file.
            self.pending_events.append(transition)
            self.last_queued_sequence = sequence

    # The writer publishes the loss count from this snapshot even if the producer has already polled again.
    def write(
        self,
        status: dict[str, Any],
        status_path: Path,
        events_path: Path,
        save: Callable[[Path, dict[str, Any]], None],
        event: Callable[[Path, dict[str, Any]], None],
    ) -> bool:
        diagnostics = status.get("diagnostics")
        if diagnostics is None and self.dropped_events and status.get("state") == "stopped":
            # Retain loss evidence without presenting the last live diagnostics as current at shutdown.
            diagnostics = status["diagnostics"] = {"schema_version": 1, "available": False}
        if diagnostics is not None:
            self._queue_events(diagnostics.get("timeline", []))
            diagnostics["reporting_errors"] = self.output_errors
            diagnostics["reporting_dropped_events"] = self.dropped_events
        try:
            save(status_path, status)
        except OSError, SecurityError:
            self.output_errors += 1
        changed = bool(self.pending_events)
        while self.pending_events:
            try:
                event(events_path, self.pending_events[0])
            except OSError, SecurityError:
                self.output_errors += 1
                break  # Retry this transition before later ones, including during final shutdown.
            else:
                self.pending_events.popleft()
        if diagnostics is not None:
            diagnostics["reporting_errors"] = self.output_errors
        return changed


class ReportWriter:
    """Keep optional disk writes off the charger event loop with a bounded backlog."""

    # The worker receives only redacted snapshots and owns all writes, including the final stopped status.
    def __init__(self, write: Callable[[dict[str, Any]], object], *, ownership: BinaryIO | None = None) -> None:
        self.write = write
        self.ownership = ownership
        self.pending: deque[dict[str, Any]] = deque(maxlen=20)
        self.changed = threading.Condition()
        self.closed = False
        self.thread = threading.Thread(target=self._run, name="ics-status-writer", daemon=True)
        self.thread.start()

    # Copy each published report so reporting errors cannot mutate what the management API is reading.
    def submit(self, status: dict[str, Any]) -> None:
        snapshot = deepcopy(status)
        with self.changed:
            if not self.closed:
                self.pending.append(snapshot)
                self.changed.notify()

    # Disk delay may discard the oldest queued reports, but it never holds the producer's lock.
    def _run(self) -> None:
        with self.ownership if self.ownership is not None else nullcontext():
            while True:
                with self.changed:
                    self.changed.wait_for(lambda: bool(self.pending) or self.closed)
                    if not self.pending:
                        return
                    status = self.pending.popleft()
                try:
                    self.write(status)
                except Exception as error:
                    # One bad snapshot must not end reporting or hide subsequent state.
                    _LOGGER.error("Could not write an iCS status snapshot (%s)", type(error).__name__)

    # A responsive sink records the final status in order. Shutdown can finish even if the sink is stalled.
    async def close(self, status: dict[str, Any]) -> None:
        with self.changed:
            self.pending.append(deepcopy(status))
            self.closed = True
            self.changed.notify()
        with suppress(TimeoutError):
            async with asyncio.timeout(1):
                while self.thread.is_alive():
                    await asyncio.sleep(0.01)
