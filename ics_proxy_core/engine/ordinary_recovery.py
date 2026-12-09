"""Restore only positively identified ordinary owner authority after an admitted station-zero recovery."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from ..commands import remote_stop_transaction
from .command_processor import CommandPriority
from .control_state import ControlState
from .managed_sources import ORDINARY_HOLD, ORDINARY_SOURCE
from .native_bounded import NativeReadinessError
from .recovery_contracts import AuthorityStamp, GateDecision, Pending, Prerequisite, require_allowed
from .rpc import UnavailableError
from .store import RecoveryRequiredError, fingerprint

if TYPE_CHECKING:
    from .managed import ManagedController
    from .trial_handover_evidence import HandoverEvidence

SOURCE = ORDINARY_SOURCE
UNPLUGGED_STOP_GRACE = 15


@dataclass(frozen=True)
class OrdinaryCompletion:
    """One completed physical release awaiting its exact bookkeeping write."""

    hold: dict[str, Any]
    authority: AuthorityStamp
    completed_at: float


class OrdinaryRecovery:
    """Recover station authority and close only an exact stale session under its own zero hold."""

    # The existing controller retains all native/resource/zero and outgoing ownership guards.
    def __init__(self, controller: ManagedController) -> None:
        self.c = controller
        self.control = controller.session.gateway.controls.decisions.recovery
        self.source_published = False
        self.completion: OrdinaryCompletion | None = None

    # Use the shared owner's exact normal-Start provenance.
    def verified_normal(self) -> bool:
        return self.control.verified_normal(self.c.charging)

    # Check that ordinary recovery owns the current app intent.
    def ordinary(self) -> bool:
        return self.control.ordinary(self.c.charging)

    # Check whether the saved hold still belongs to this app intent.
    def active(self) -> bool:
        return self.control.ordinary_active(self.c)

    # The immutable accepted Start binds identity; a connector number or native session number alone cannot do so.
    def start_digest(self, local: int | None) -> str | None:
        if local is None:
            return None
        row = self.c.session.journal.db.execute(
            "SELECT start FROM transactions WHERE local=? AND stop IS NULL", (local,)
        ).fetchone()
        return fingerprint(json.loads(row["start"])) if row is not None else None

    # Match this app intent to the exact mapped Start or the retained closing report after unplug.
    def held_unplugged_session(self) -> int | None:
        j = self.c.session.journal
        hold = j.get(ORDINARY_HOLD, {})
        local = hold.get("closure_local", hold.get("local"))
        if (
            not self.active()
            or hold.get("reason") != "unplugged_session_pending"
            or type(local) is not int
            or not 0 < local < 2**31
            or j.vendor_id(local) is None
        ):
            return None
        active = j.active()
        if active is None:
            return local if j.outcomes.stop_report_closed(local) else None
        if active == local == hold.get("local") and self.start_digest(local) == hold.get("start"):
            return local
        return None

    # Apply the shared owner's source proof without changing the ordinary recovery record.
    def source(self, native: HandoverEvidence) -> dict[str, Any] | None:
        return self.c.session.gateway.controls.decisions.schedule.ordinary_source(self, native)

    # Publish or revoke the latest source proof through the shared owner.
    def observe(self, native: HandoverEvidence) -> None:
        return self.control.observe_ordinary(self, native)

    # Check whether this introduction or an existing hold needs ordinary recovery.
    def needed(self) -> bool:
        return self.control.ordinary_needed(self)

    # Check whether the two reports describe the same session closing.
    def closure_gap(self, native: HandoverEvidence) -> bool:
        return self.control.ordinary_closure_gap(self, native)

    # Execute the zero proof under the shared owner's exact restrictive claim.
    async def hold(self, reason: str, *, owner_closure: int | None = None) -> None:
        guard = self.c.commands.decide(
            lambda: self.control.claim_ordinary_hold(self, reason, owner_closure=owner_closure),
            priority=CommandPriority.RESTRICT,
        )
        await self.c.session.gateway.controls.ensure_ceiling(guard=guard)

    # This guard also runs inside the real positive RPC gate after all native HTTP waits.
    def require_authority(self, local: int | None, *, introduced: bool = True) -> None:
        require_allowed(self.authority_decision(local, introduced=introduced))

    # Check the exact source and owner at the positive send gate.
    def authority_decision(self, local: int | None, *, introduced: bool = True) -> GateDecision:
        return self.control.ordinary_authority(self, local, introduced=introduced)

    # Repair a superseded Boot's zero introduction only after the full current zero and source proof.
    def confirm_zero_introduction(self, native: HandoverEvidence, local: int | None) -> None:
        require_allowed(self.zero_introduction_decision(native, local))

    # A zero-only introduction acknowledges current proof without replaying Start, Stop or another domain's duty.
    def zero_introduction_decision(self, native: HandoverEvidence, local: int | None) -> GateDecision:
        return self.c.commands.decide(lambda: self.control.confirm_ordinary_zero(self, native, local))

    # Check that native and ledger observations still identify the same session.
    def session_decision(self, native: HandoverEvidence, local: int) -> GateDecision:
        return self.control.ordinary_session(self, native, local)

    # Retry the journal note under the exact release that already completed, without touching the charger.
    def finish_recovery(self) -> bool:
        return self.c.commands.decide(lambda: self.control.settle_ordinary(self))

    # A mapped session may unplug after the replacement Boot's audit but before an automatic outage Pause.
    async def prepare_offline_pause(self) -> None:
        c = self.c
        probe = c.commands.decide(
            lambda: self.control.prepare_offline_pause(c, check_unplug=True), priority=CommandPriority.RESTRICT
        )
        if probe is None:
            return
        local, authority = probe
        native = await c.native.read_result(closing_local=local)
        sequence = c.native.last_resolved_read

        # A new intent, Boot, lifecycle or native observation requires its own decision.
        def complete() -> None:
            if (
                c.authority() != authority
                or c.session.journal.active() != local
                or c.native.last_resolved_read != sequence
            ):
                return
            if not isinstance(native, Pending):
                self.control.record_mapped_unplug(c.native, native, c.current.selected())
            self.control.prepare_offline_pause(c)

        c.commands.decide(complete, priority=CommandPriority.RESTRICT)

    # Observe the exact owner hold even without iCS. Only the station ceiling may be reasserted here.
    async def recover_owner_closure(self, local: int) -> Pending | None:
        c = self.c
        await self.hold("native_closure_pending", owner_closure=local)
        authority = c.authority()
        native = await c.native.read(owned=True, closing_local=local)
        sequence = c.native.last_resolved_read
        return c.commands.decide(
            lambda: self.control.complete_owner_closure(self, local, native, authority, sequence),
            priority=CommandPriority.RESTRICT,
        )

    async def request_unplugged_stop(self, local: int | None) -> None:
        """Allow a single exact Stop after the unplugged session's grace period."""
        from .control_decisions import StopDecision

        c, j, g = self.c, self.c.session.journal, self.c.session.gateway
        hold = j.get(ORDINARY_HOLD, {})
        observed_at = hold.get("at_epoch")
        if (
            local is None
            or hold.get("closure_local") != local
            or hold.get("reason") != "unplugged_session_pending"
            or "closure_stop" in hold
            or type(observed_at) not in (int, float)
            or not time.time() - observed_at >= UNPLUGGED_STOP_GRACE
        ):
            return
        authority = c.authority()
        if authority is None or authority.ticket is None:
            return

        try:
            await c.native.read(closing_local=local, stop_only=True)
            sequence = c.native.last_resolved_read

            # A queued command can use only the original hold and this exact fresh charger reading.
            def guard() -> None:
                if (
                    c.stopping
                    or g.retiring()
                    or j.fault.latched()
                    or not self.ordinary()
                    or not self.active()
                    or j.phase.read().value != "recovering"
                    or c.authority() != authority
                    or j.get(ORDINARY_HOLD) != hold
                    or j.active() != local
                    or j.vendor_id(local) is None
                    or self.start_digest(local) != hold.get("start")
                    or not ControlState(j.get("control", {})).explicit_local_hold
                    or c.native.last_resolved_read != sequence
                    or not c.native.stop_zero_verified(local)
                ):
                    raise RecoveryRequiredError("unplugged Stop awaits its current exact station-zero hold")
                c.native.spec.require_boot(j.get("boot"))

            boot, ticket = authority.scope.boot, uuid4().hex

            # Reuse the shared owner's Stop decision at the point where a send becomes possible.
            def dispatch(_action: str) -> None:
                decision, predecessor = g.controls.decisions.session_stop_decision(local, boot, c.native)
                if decision is StopDecision.CLOSED:
                    raise RecoveryRequiredError("unplugged Stop has already closed")
                # Save possible dispatch or the exact predecessor decision before any send.
                attempt: dict[str, Any] = {"ticket": ticket, "boot": boot, "decision": decision.value}
                if predecessor:
                    attempt["predecessor"] = predecessor
                with j.atomic():
                    j.put(ORDINARY_HOLD, {**hold, "closure_stop": attempt})
                if decision is not StopDecision.SEND:
                    raise RecoveryRequiredError("unplugged Stop awaits the preceding exact Stop")

            async with g.charger.sequence(
                0,
                guard,
                on_dispatch=dispatch,
                owner_scope=j.outcomes.owner_scope(None, ticket, boot),
                late_reply_action="RemoteStopTransaction",
            ) as call:
                await call("RemoteStopTransaction", remote_stop_transaction(local))
        except RecoveryRequiredError, UnavailableError, TimeoutError:
            return  # Only independently verified closure can release the hold.

    # The local zero hold and exact Stop can run before vendor registration. Only app restoration needs it.
    async def recover(self) -> Pending | None:
        c = self.c
        await self.hold("restricted_introduction")
        journal = c.session.journal
        await self.request_unplugged_stop(journal.active())
        owner_wait = self.control.held_owner_stop_pending(c)
        active = journal.active()
        cloud_wait = (
            Pending(Prerequisite.CLOUD, "ordinary recovery awaits the current cloud connection")
            if not self.control.cloud_ready(c) and not owner_wait
            else None
        )
        # While offline, discover an unplug or confirm physical closure after the exact Stop report.
        if cloud_wait is not None:
            known_unplug = self.held_unplugged_session() is not None
            needs_native = (
                known_unplug if active is None else not known_unplug and journal.vendor_id(active) is not None
            )
            if not needs_native:
                return cloud_wait
        closing_local = active if journal.is_owner_session(active) else None
        try:
            native = await c.native.read_result(owned=owner_wait, closing_local=closing_local)
        except NativeReadinessError as error:
            if not error.unplugged_at_zero or not self.closure_gap(error.native):
                raise
            return cloud_wait or Pending(Prerequisite.LIFECYCLE, "ordinary zero hold awaits exact native closure")
        if isinstance(native, Pending):
            if (
                active is not None
                and isinstance(native.cause, NativeReadinessError)
                and native.cause.unplugged_at_zero
                and native.cause.native.physical.native_transaction_id == active == journal.active()
                and journal.vendor_id(active) is not None
            ):
                await self.hold("unplugged_session_pending")
            return cloud_wait or native
        if cloud_wait is not None:
            return cloud_wait
        ready = self.control.ordinary_preflight(self, native)
        if isinstance(ready, Pending):
            return ready
        hold, local = ready
        progress = await c.recovery.restore(continuing_local=local)
        if not progress.shared:
            return progress.pending
        assert progress.operation is not None and progress.operation.published_authority is not None
        self.completion = OrdinaryCompletion(hold, progress.operation.published_authority, time.time())
        self.finish_recovery()
        return None
