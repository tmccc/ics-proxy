"""Commit first ownership metadata atomically and repair only the exact pristine interrupted shape."""

from __future__ import annotations

import sqlite3
from typing import Any

from .security import SecurityError
from .store import Journal

EMPTY_BOOTSTRAP_TABLES = frozenset(
    {
        "transactions",
        "receipts",
        "outbox",
        "delivery_replies",
        "delivery_reply_authorization",
        "transient_delivery_retries",
        "report_timeouts",
        "mutations",
        "vendor_command_scope",
        "vendor_profile_effects",
        "vendor_plan_effects",
        "owner_command_wires",
        "owner_start_sessions",
        "trial_resources",
        "inbound_receipts",
        "transaction_clock_discontinuities",
        "rejected_observations",
        "rejected_meter_payloads",
    }
)


# A fresh journal and a baseline-only crash cannot have acquired other durable state.
def _empty_bootstrap_tables(db: sqlite3.Connection) -> bool:
    tables = {
        row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
    }
    if tables - EMPTY_BOOTSTRAP_TABLES - {"meta"}:
        return False
    return not any(
        db.execute('SELECT 1 FROM "' + table + '" LIMIT 1').fetchone()
        for table in sorted(tables & EMPTY_BOOTSTRAP_TABLES)
    )


# Retain the exact known interrupted shape for older journals.
def pristine_interrupted_bootstrap(db: sqlite3.Connection) -> bool:
    keys = {row[0] for row in db.execute("SELECT key FROM meta")}
    return keys == {"identity", "trial_baseline"} and _empty_bootstrap_tables(db)


# The constructor also calls this on its read-only snapshot, before journal normalization.
def require_trial_bootstrap(db: sqlite3.Connection, *, baseline_missing: bool, phase_missing: bool) -> None:
    if baseline_missing:
        foreign_meta = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'").fetchone() and (
            db.execute("SELECT 1 FROM meta WHERE key!='identity' LIMIT 1").fetchone()
        )
        if foreign_meta or not _empty_bootstrap_tables(db):
            raise SecurityError("trial requires a new journal or its original verified baseline")
    elif phase_missing and not pristine_interrupted_bootstrap(db):
        raise SecurityError("interrupted trial bootstrap contains unrelated state")


# Existing phase-bearing journals retain their authority; only the exact hardware-untouched legacy gap is completed.
def initialize_trial_baseline(journal: Journal, baseline: dict[str, Any]) -> None:
    with journal.atomic():
        saved = journal.get("trial_baseline")
        phase_missing = journal.phase.read().value is None
        if saved is not None and saved != baseline:
            raise SecurityError("journal belongs to another trial baseline")
        require_trial_bootstrap(journal.db, baseline_missing=saved is None, phase_missing=phase_missing)
        if saved is None:
            journal.put("trial_baseline", baseline)
        if phase_missing:
            journal.phase.prepare()
        journal.db.execute(
            "CREATE TABLE IF NOT EXISTS trial_resources("
            "key TEXT PRIMARY KEY,desired TEXT,confirmed TEXT,state TEXT NOT NULL,observed_digest TEXT)"
        )
        journal.db.execute(
            "CREATE INDEX IF NOT EXISTS trial_resources_live ON trial_resources(state) WHERE state!='absent_verified'"
        )
