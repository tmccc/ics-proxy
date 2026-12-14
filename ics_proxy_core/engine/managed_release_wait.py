"""Recognize a closed, mapped Stop whose actual cloud acknowledgement can safely be awaited at zero."""

from __future__ import annotations

from contextlib import closing
from itertools import chain

from .events import OBSERVATION_ACTIONS
from .managed_sources import awaiting_owner_start
from .store import Journal
from .transient_delivery import SILENCE_KEY


# Routine observations wait for delivery without owning or changing any physical command.
def awaiting_observations(journal: Journal) -> bool:
    rows = journal.db.execute(
        "SELECT q.action,q.state,q.local,t.vendor FROM outbox q LEFT JOIN transactions t ON t.local=q.local "
        "ORDER BY q.seq"
    )
    with closing(rows):
        found = False
        for action, state, local, vendor in rows:
            if action not in OBSERVATION_ACTIONS or state not in ("queued", "inflight"):
                return False
            if local is not None and vendor is None:
                return False
            found = True
        return found


# Exact closed Stops and routine known observations can wait together for real cloud acknowledgements.
def awaiting_known_stops(journal: Journal) -> bool:
    return not awaiting_owner_start(journal) and _known_stops(journal, ("queued", "inflight"))


# Recovered or refused Stops still require acknowledgement before the charger can open another session.
def queued_known_stops(journal: Journal) -> bool:
    delayed = journal.get(SILENCE_KEY, {})
    return (
        not journal.pending_recovered_cloud_stop()
        and not journal.db.execute(
            "SELECT 1 FROM transient_delivery_retries JOIN outbox USING(token) WHERE action='StopTransaction' LIMIT 1"
        ).fetchone()
        and isinstance(delayed, dict)
        and delayed.get("action") != "StopTransaction"
        and _known_stops(journal, ("queued",))
    )


# Apply the same exact Stop and observation checks with the caller's allowed delivery states.
def _known_stops(journal: Journal, accepted_states: tuple[str, ...]) -> bool:
    # Decode both Stop values as before. SQLite equality alone can accept two malformed TEXT values.
    # Routine meter samples need neither their payload nor a copy of the transaction's saved Stop.
    rows = journal.db.execute(
        "SELECT q.action,q.local,q.state,t.vendor,"
        "CASE WHEN q.action='StopTransaction' THEN t.stop END,"
        "CASE WHEN q.action='StopTransaction' THEN q.payload END "
        "FROM outbox q LEFT JOIN transactions t ON t.local=q.local ORDER BY q.seq"
    )
    with closing(rows):
        # An empty queue must not consult unrelated command or session evidence.
        first = rows.fetchone()
        if (
            first is None
            or journal.active() is not None
            or journal.outcomes.vendor_evidence().unfinished
            or journal.db.execute("SELECT 1 FROM mutations WHERE state!='confirmed' LIMIT 1").fetchone()
        ):
            return False
        stop_pending = False
        for action, local, state, vendor, stop, payload in chain((first,), rows):
            if state not in accepted_states:
                return False
            if action in OBSERVATION_ACTIONS and (local is None or vendor is not None):
                continue
            if action != "StopTransaction" or vendor is None or stop != payload:
                return False
            stop_pending = True
        return stop_pending
