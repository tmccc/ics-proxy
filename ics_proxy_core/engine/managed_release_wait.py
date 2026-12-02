"""Recognize a closed, mapped Stop whose actual cloud acknowledgement can safely be awaited at zero."""

from __future__ import annotations

from .events import OBSERVATION_ACTIONS
from .managed_sources import awaiting_owner_start
from .store import Journal


# Routine observations wait for delivery without owning or changing any physical command.
def awaiting_observations(journal: Journal) -> bool:
    rows = journal.db.execute(
        "SELECT q.action,q.state,q.local,t.vendor FROM outbox q LEFT JOIN transactions t ON t.local=q.local"
    ).fetchall()
    return bool(rows) and all(
        action in OBSERVATION_ACTIONS and state in ("queued", "inflight") and (local is None or vendor is not None)
        for action, state, local, vendor in rows
    )


# Exact closed Stops and routine known observations can wait together for real cloud acknowledgements.
def awaiting_known_stops(journal: Journal) -> bool:
    return not awaiting_owner_start(journal) and _known_stops(journal, ("queued", "inflight"))


# Recovered or refused Stops still require acknowledgement before the charger can open another session.
def queued_known_stops(journal: Journal) -> bool:
    return (
        not journal.pending_recovered_cloud_stop()
        and not journal.db.execute(
            "SELECT 1 FROM transient_delivery_retries JOIN outbox USING(token) WHERE action='StopTransaction' LIMIT 1"
        ).fetchone()
        and _known_stops(journal, ("queued",))
    )


# Apply the same exact Stop and observation checks with the caller's allowed delivery states.
def _known_stops(journal: Journal, accepted_states: tuple[str, ...]) -> bool:
    rows = journal.db.execute(
        "SELECT q.action,q.payload,q.local,q.state,t.stop,t.vendor FROM outbox q "
        "LEFT JOIN transactions t ON t.local=q.local ORDER BY q.seq"
    ).fetchall()
    if (
        not rows
        or journal.active() is not None
        or journal.outcomes.vendor_evidence().unfinished
        or journal.db.execute("SELECT 1 FROM mutations WHERE state!='confirmed' LIMIT 1").fetchone()
    ):
        return False
    stop_pending = False
    for action, payload, local, state, stop, vendor in rows:
        if state not in accepted_states:
            return False
        if action in OBSERVATION_ACTIONS and (local is None or vendor is not None):
            continue
        if action != "StopTransaction" or vendor is None or stop != payload:
            return False
        stop_pending = True
    return stop_pending
