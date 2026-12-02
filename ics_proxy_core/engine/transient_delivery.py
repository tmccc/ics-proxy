"""Bound automatic retries for an exact mapped report with a correlated transient rejection."""

from __future__ import annotations

import math
import re
import time
from dataclasses import replace

from ..frames import Frame
from .managed_stop_delivery import REJECTION, stop_identity
from .store import Delivery, Journal, RecoveryRequiredError, fingerprint

ATTEMPTS = 3
RETRY_INTERVAL = 5.0


# Fingerprint the exact transaction evidence eligible for automatic retransmission.
def _identity(journal: Journal, item: Delivery) -> str | None:
    if item.action == "StopTransaction":
        # An independently approved retry still obeys its original exact rejection and review rules.
        if journal.get(REJECTION, {}).get("delivery_token") == item.token:
            return None
        try:
            return fingerprint(stop_identity(journal, item))
        except RecoveryRequiredError:
            return None
    if (
        item.action == "MeterValues"
        and type(item.transaction) is int
        and item.payload.get("transactionId") == item.transaction
    ):
        vendor = journal.vendor_id(item.transaction)
        if vendor is not None:
            return fingerprint((item.action, item.transaction, vendor, item.payload))
    return None


# Validate the persisted retry record against the exact current queue item.
def _retry_record(journal: Journal, item: Delivery, identity: str | None = None) -> tuple[int, float]:
    record = journal.db.execute(
        "SELECT identity,errors,next_epoch,reply_digest FROM transient_delivery_retries WHERE token=?", (item.token,)
    ).fetchone()
    if record is None:
        return 0, 0.0
    identity = identity or _identity(journal, item)
    errors, next_epoch = record["errors"], record["next_epoch"]
    if (
        identity is None
        or identity != record["identity"]
        or type(errors) is not int
        or not 1 <= errors < ATTEMPTS
        or type(next_epoch) not in (int, float)
        or not math.isfinite(next_epoch)
        or next_epoch <= 0
        or not isinstance(record["reply_digest"], str)
        or re.fullmatch(r"[0-9a-f]{64}", record["reply_digest"]) is None
    ):
        raise RecoveryRequiredError("transient retry does not identify its original report and deadline")
    return errors, next_epoch


# Reserve retries for correlated transient errors on supported transaction reports.
def can_retry_call_error(journal: Journal, item: Delivery, answer: Frame) -> bool:
    if answer[:3] != [4, item.token, "InternalError"]:
        return False
    identity = _identity(journal, item)
    return identity is not None and _retry_record(journal, item, identity)[0] < ATTEMPTS - 1


# Persist the wait and return the same report to the queue in one journal transaction.
def defer_after_call_error(
    journal: Journal, item: Delivery, answer: Frame, waits: dict[str, tuple[float, float]]
) -> bool:
    if not can_retry_call_error(journal, item, answer):
        return False
    with journal.atomic():
        if journal.next_delivery() != replace(item, state="inflight"):
            raise RecoveryRequiredError("transient refusal no longer identifies the exact sent report")
        identity = _identity(journal, item)
        if identity is None:
            raise RecoveryRequiredError("transient refusal lost its original report identity")
        errors = _retry_record(journal, item, identity)[0] + 1
        delay = RETRY_INTERVAL * errors
        next_epoch = time.time() + delay
        deadline = time.monotonic() + delay
        journal.db.execute(
            "INSERT OR REPLACE INTO transient_delivery_retries VALUES(?,?,?,?,?)",
            (item.token, identity, errors, next_epoch, fingerprint(answer)),
        )
        # This transition also removes the saved reply in the same transaction.
        journal.db.execute("UPDATE outbox SET state='queued' WHERE token=?", (item.token,))
    waits.clear()
    waits[item.token] = next_epoch, deadline
    return True


# Use an elapsed wait in the running process and bound its reconstruction after restart.
def retry_deferred(journal: Journal, item: Delivery, waits: dict[str, tuple[float, float]]) -> bool:
    if item.action not in ("StopTransaction", "MeterValues"):
        return False
    errors, next_epoch = _retry_record(journal, item)
    if not errors:
        waits.clear()
        return False
    previous = waits.get(item.token)
    if previous is not None and previous[0] == next_epoch:
        return time.monotonic() < previous[1]
    # Replacement uses the persisted deadline, capped so a wall-clock rewind cannot prolong it indefinitely.
    remaining = min(max(0.0, next_epoch - time.time()), RETRY_INTERVAL * errors)
    waits.clear()
    waits[item.token] = next_epoch, time.monotonic() + remaining
    return remaining > 0
