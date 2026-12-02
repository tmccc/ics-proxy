"""Bounded, single-start tag grants from an explicitly trusted authenticated vendor."""

from __future__ import annotations

import time
import uuid
from typing import Any

from .auth_info import tag_key
from .store import ConflictError, Journal


class VendorAuthorisation:
    """Changing app-generated idTags do not become an unrestricted offline allowlist."""

    # Persist only a tag digest, one pending start and its expiry; the normal transaction owns its actual tag.
    def __init__(self, journal: Journal, ttl: int) -> None:
        self.journal, self.ttl = journal, ttl
        self._deadline: tuple[str, float, float] | None = None

    # Keep the durable wall expiry for replacement and use elapsed time while this process owns the grant.
    def _save_timed(self, grant: dict[str, Any], token: str) -> None:
        expires, deadline = time.time() + self.ttl, time.monotonic() + self.ttl
        self.journal.put("vendor_start_grant", {**grant, "expires": expires})
        self._deadline = token, expires, deadline

    # Use the elapsed deadline for the matching live grant and the saved expiry after restart.
    def _unexpired(self, grant: dict[str, Any]) -> bool:
        expires = grant.get("expires")
        if not isinstance(expires, (int, float)) or isinstance(expires, bool):
            return False
        elapsed = self._deadline
        if elapsed is not None and elapsed[:2] == (grant.get("token"), expires):
            return time.monotonic() < elapsed[2]
        return expires > time.time()

    # Keep a grant bound to its unresolved request until the charger refuses it or reports a session.
    def _pending(self, grant: dict[str, Any]) -> bool:
        return (
            bool(grant)
            and grant.get("local") is None
            and self.journal.outcomes.status(grant.get("mutation")) != "Rejected"
        )

    # Arm one authenticated start before forwarding so a nested Authorize can be answered without deadlock.
    def reserve(self, tag: str, *, prepared: bool = False) -> str:
        previous = self.journal.get("vendor_start_grant", {})
        if previous and previous.get("local") is None:
            raise ConflictError("an earlier vendor start is still awaiting a transaction")
        token = uuid.uuid4().hex
        self._save_timed(
            {
                "digest": tag_key(tag),
                "token": token,
                **({"prepared": True} if prepared else {}),
            },
            token,
        )
        return token

    # Expiry cannot finish a Start's lifecycle. An actual refusal can.
    def pending(self) -> bool:
        return self._pending(self.journal.get("vendor_start_grant", {}))

    # An expired grant still owns unresolved command evidence, but it can no longer authorize a new session.
    def expired_pending(self) -> bool:
        grant = self.journal.get("vendor_start_grant", {})
        return self._pending(grant) and grant.get("prepared") is not True and not self._unexpired(grant)

    # A grant authorises only its bounded pending start or the currently open transaction bound to that grant.
    def allows(self, tag: str, *, issuing: str | None = None) -> bool:
        grant = self.journal.get("vendor_start_grant", {})
        if (
            grant.get("digest") != tag_key(tag)
            or (grant.get("prepared") is True and grant.get("token") != issuing)
            or self.journal.outcomes.status(grant.get("mutation")) == "Rejected"
        ):
            return False
        local = grant.get("local")
        return (local is None and self._unexpired(grant)) or (local is not None and self.journal.active() == local)

    # Only the actual wire owner can make its prepared grant available to incoming charger reports.
    def issue(self, token: str) -> None:
        grant = self.journal.get("vendor_start_grant", {})
        if grant.get("token") != token or grant.get("prepared") is not True:
            raise ConflictError("vendor Start no longer owns the prepared authorization grant")
        grant.pop("prepared")
        self._save_timed(grant, token)

    # Bind once; a subsequent transaction cannot reuse the pending grant after its original session stops.
    def consume(self, tag: str, local: int) -> None:
        grant = self.journal.get("vendor_start_grant", {})
        if (
            grant.get("digest") == tag_key(tag)
            and grant.get("prepared") is not True
            and grant.get("local") in (None, local)
            and self.journal.outcomes.status(grant.get("mutation")) != "Rejected"
        ):
            self.journal.outcomes.bind_vendor_start(grant.get("mutation"), local)
            self.journal.put("vendor_start_grant", {**grant, "local": local})

    # An actual refusal revokes this request only, never a replacement's newer grant.
    def revoke(self, token: str) -> None:
        if self.journal.get("vendor_start_grant", {}).get("token") == token:
            self.journal.put("vendor_start_grant", {})

    # A completed transaction cannot leave a reusable historical start permission behind.
    def retire(self, local: int) -> None:
        if self.journal.get("vendor_start_grant", {}).get("local") == local:
            self.journal.put("vendor_start_grant", {})
