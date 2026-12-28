# Modified for the standalone iCS proxy repository.
"""Durable local ownership with a physical station ceiling and an explicit zero-current hold."""

from __future__ import annotations

import asyncio
import sqlite3
import sys
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from typing import Any

from .. import commands
from ..constants import HUB_PROFILE_ID, MANAGED_DEFAULT_CURRENT_A
from ..frames import Frame
from .command_outcomes import transaction_reply_status
from .command_processor import CommandPriority, CommandProcessor
from .composite import (
    CompositeCoverageError,
    CompositeTiming,
    ExcessiveCompositeError,
    FutureScheduleError,
    ReleaseTiming,
    verify_composite,
)
from .connection_scope import CloudAttemptScope
from .control_decisions import (
    ControlDecisions,
    ProveStop,
    StopReplyRejectedError,
    StopReplyUnconfirmedError,
    StopZeroEvidence,
)
from .incident_observation import IncidentObservation, ObservationKind, ObservedReply
from .managed_intent import decode_intent, read_pause_claim
from .policy import DeniedError, Policy, number
from .recovery_contracts import (
    ALLOW,
    CallResult,
    CapPending,
    FailureKind,
    GateDecision,
    Guard,
    NotSent,
    OwnedReleaseResult,
    Pending,
    Prerequisite,
    ReleaseHandoff,
    Reply,
    ResultCall,
    require_allowed,
)
from .release_attempt import ReleaseAttempt
from .rpc import Peer, UnavailableError, ValidationPreemptedError, profile_status
from .security import SecurityError
from .start_handoff import (
    OwnedStartResult,
    PrepareScheduledStop,
    ScheduledStop,
    StartAttempt,
    StartHandoff,
    StartHandoffContext,
)
from .station import StationChoice
from .store import Journal, RecoveryRequiredError, ReleaseDeferredError, StationZeroStorageError, fingerprint

Call = Callable[[str, dict[str, Any]], Awaitable[Frame]]
COMPOSITE_RETRY_SECONDS = 1.0


class ControlSupersededError(DeniedError):
    """A specific newer durable control ticket retired this operation's ownership."""


class _StopAlreadyHandledError(Exception):
    """The exact session closed or an earlier Stop was accepted during outgoing validation."""


@dataclass
class _ScheduledStopOperation:
    """The exact timer belongs to this live Start's ticket until publication or rollback."""

    ticket: str
    stop: ScheduledStop
    armed: bool = False


# Translate genuine technical failures once at the executor boundary; ordinary prerequisites never enter here.
def failure_kind(error: BaseException | None) -> FailureKind | None:
    if error is None:
        return None
    if type(error) in (ControlSupersededError, ValidationPreemptedError):
        return FailureKind.SUPERSEDED
    if isinstance(error, sqlite3.Error):
        return FailureKind.STORAGE
    if isinstance(error, SecurityError):
        return FailureKind.STRICT
    if isinstance(error, (UnavailableError, TimeoutError, OSError)):
        return FailureKind.TRANSPORT
    if isinstance(error, (DeniedError, RecoveryRequiredError)):
        return FailureKind.CONTROL
    return FailureKind.UNKNOWN


# Retirement must finish before caller cancellation is re-raised, because its children can still use the journal.
async def join_retirement[T](task: asyncio.Task[T]) -> T:
    cancellation: asyncio.CancelledError | None = None
    while True:
        try:
            result = await asyncio.shield(task)
            break
        except asyncio.CancelledError as error:
            if task.cancelled():
                raise
            cancellation = cancellation or error
        except Exception as failure:
            # This retirement boundary retains cleanup failure as the cause of a pending caller cancellation.
            if cancellation is not None:
                raise cancellation from failure
            raise
    if cancellation is not None:
        raise cancellation
    return result


# Read compatibility evidence through the journal's sole Start lifecycle owner.
def local_start_receipt(j: Journal) -> dict[str, Any]:
    return j.starts.receipt()


# Retire only the exact prepared receipt while preserving later owner claims.
def retire_unsent_local_start(j: Journal, ticket: str | None) -> None:
    j.starts.retire_prepared(ticket)


# Normalize old unbound evidence without replaying the Start command.
def recover_unreported_local_start(j: Journal) -> None:
    j.starts.recover_legacy()


class LocalControl:
    """A stopped software session cannot be restarted by an already installed native timer."""

    # Confirmation belongs to an exact Boot; only the desired limit and hold survive restart.
    def __init__(
        self, journal: Journal, peer: Peer, policy: Policy, epoch: Callable[[], int], boot: Callable[[], str | None]
    ) -> None:
        self.journal, self.peer, self.policy, self.epoch = journal, peer, policy, epoch
        self.boot = boot
        self.command_processor: CommandProcessor | None = None
        self._confirmed: tuple[int, str | None, float] | None = None
        self.composite_clock: Callable[[], datetime] = lambda: datetime.now(UTC)
        self.composite_time_outside_coverage = False
        self.composite_clock_source: Callable[[], str] = lambda: "unverified"
        self.release_timing = ReleaseTiming()
        self._revision = 0
        self._operations: set[asyncio.Task[Any]] = set()
        self._completions: set[asyncio.Task[Any]] = set()
        self._retirement: asyncio.Task[None] | None = None
        self._stopping: asyncio.Task[Frame] | None = None
        self._stop_ticket: str | None = None
        self._stop_owner: tuple[object, ...] | None = None
        self.decisions = ControlDecisions(self)
        self._release_ticket: str | None = None
        self._unsent_release: tuple[str, dict[str, Any]] | None = None
        self._scheduled_stop: _ScheduledStopOperation | None = None
        self.release_attempt: ReleaseAttempt | None = None
        self.authorize: Callable[[str], bool] | None = None
        self.owner_start_seconds: Callable[[str, str | None], int | None] = lambda _tag, _request: None
        self.prepare_station: Callable[[ResultCall, int], Awaitable[StationChoice | NotSent]] | None = None
        self.require_retained_station: Callable[[float], Awaitable[None]] | None = None
        self.retained_ceiling_exceeded: Callable[[], None] | None = None
        self.station_missing: Callable[[], bool] = lambda: False
        self.incident_observer: Callable[[IncidentObservation], None] | None = None

    # Offer small facts to optional reporting and keep its reads and failures outside control decisions.
    def observe_incident(
        self, kind: ObservationKind, request: str | None, ticket: str, reply: ObservedReply | None = None
    ) -> None:
        observer = self.incident_observer
        if observer is None or request is None:
            return
        pause_ticket = None
        try:
            intent = decode_intent(self.journal.get("managed_control_intent"))
            if intent.mode == "paused":
                claim = read_pause_claim(self.journal)
                if claim.complete and claim.revision == intent.revision:
                    pause_ticket = claim.ticket
        except OSError, ValueError, TypeError, RecursionError, sqlite3.Error, SecurityError:
            intent = None
        try:
            observer(IncidentObservation(kind, request, ticket, intent, pause_ticket, reply))
        except Exception:
            pass  # The observer can fail independently while the owned charger sequence must continue.

    # Client cancellation cannot abandon a safety sequence halfway through its physical effects.
    async def _owned[T](self, operation: Coroutine[Any, Any, T]) -> T:
        if len(self._operations) >= 32:
            operation.close()
            raise DeniedError("local operation queue is full")
        return await asyncio.shield(self._launch(operation))

    # Ordinary operations share a bounded pool; Stop additionally has one coalesced reserved slot.
    def _launch[T](self, operation: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        task = asyncio.create_task(operation)
        self._operations.add(task)
        task.add_done_callback(self._finished)
        return task

    # Completion ownership includes preflight and publication without pretending those tasks are in-flight wire writes.
    def launch_completion[T](self, operation: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        if len(self._completions) >= 32:
            operation.close()
            raise DeniedError("local completion queue is full")
        task = asyncio.create_task(operation)
        self._completions.add(task)
        task.add_done_callback(self._finished)
        return task

    # Retain operations until completion and retrieve failures even when their original caller has gone away.
    def _finished(self, task: asyncio.Task[Any]) -> None:
        self._operations.discard(task)
        self._completions.discard(task)
        if not task.cancelled():
            task.exception()

    # The gateway detaches transport first, allowing bounded RPCs to fail without leaving a journal user behind.
    async def close(self) -> None:
        if self._retirement is None:
            self._retirement = asyncio.create_task(self._retire())
        await join_retirement(self._retirement)

    # Each owned action already bounds its native/RPC work; never close its store merely because a waiter expired.
    async def _retire(self) -> None:
        for tasks in (self._completions, self._operations):
            while tasks:
                await asyncio.gather(*tuple(tasks), return_exceptions=True)
                # An already-completed gather can return before the task-done callbacks run.
                await asyncio.sleep(0)

    # Return the persisted bounded ceiling without ever raising a previous lower local limit on start.
    def desired(self) -> float:
        state = self.journal.get("control", {})
        return (
            0.0
            if state.get("inhibit")
            else number(state.get("resume_limit", self._resume_default), self.policy.max_current_a)
        )

    # A real Accepted result on the current transport is necessary before charging-capable vendor commands.
    @property
    def ready(self) -> bool:
        if self.journal.phase.read().value is not None:
            receipt = self.journal.db.execute(
                "SELECT state FROM trial_resources WHERE key=?", ("profile:" + str(HUB_PROFILE_ID),)
            ).fetchone()
            if receipt is None or receipt["state"] != "confirmed":
                return False
        return (
            not self.station_missing()
            and not self.journal.get("trial_preservation_fault")
            and not self.journal.get("trial_inventory_fault")
            and self._confirmed == (self.epoch(), self.boot(), self.desired())
        )

    # A newer Boot on the same transport needs a fresh read of the existing profile and effective schedule.
    def ceiling_needs_recheck(self) -> bool:
        if self._confirmed is None:
            return False
        epoch, boot, limit = self._confirmed
        return epoch == self.epoch() and boot != self.boot() and limit == self.desired()

    # A changed device introduction cannot inherit a confirmation or complete an older in-flight verification.
    def invalidate(self) -> None:
        self._revision += 1
        self._confirmed = None

    # Validate both transport generation and a newer stop/operation before every RPC in a sequence.
    def _check(self, epoch: int, ticket: str | None = None) -> None:
        if epoch != self.epoch():
            raise UnavailableError("local control belongs to a retired charger")
        if ticket is not None and self.journal.get("control", {}).get("ticket") != ticket:
            raise ControlSupersededError("a newer local operation superseded this request")

    # Managed selection starts at six unless an explicit value has been recorded.
    @property
    def _resume_default(self) -> float:
        return MANAGED_DEFAULT_CURRENT_A if self.journal.get("managed_mode") else self.policy.max_current_a

    # Record ownership and uncertainty before anything can be sent to the charger.
    def _claim(self, inhibit: bool, stopping: bool = False) -> tuple[int, str]:
        phase = self.journal.phase.read()
        previous = self.journal.get("control", {})
        if stopping and phase.value in ("rollback", "backend_restore_pending"):
            if self.journal.active() is None and not previous.get("start_pending"):
                raise DeniedError("trial cleanup remains frozen without a known session to stop")
        elif stopping and phase.held:
            self.journal.phase.recover()
        elif not phase.legacy_active:
            raise DeniedError("trial local controls are frozen")
        ticket = uuid.uuid4().hex
        self.journal.control.claim(previous, ticket, inhibit, stopping, self._resume_default)
        return self.epoch(), ticket

    # Complete only this operation; a retired response cannot release a newer stop's hold.
    def _complete(self, ticket: str, **changes: Any) -> None:
        self.journal.control.complete(ticket, **changes)

    # The journal's Start owner binds evidence inside the actual lifecycle transaction.
    def bind_start(self, tag: str, local: int) -> None:
        self.journal.starts.bind(tag, local)

    # The independently audited wire boundary can recognize only this owned timer payload.
    def is_arming_scheduled_stop(self, payload: dict[str, Any]) -> bool:
        operation = self._scheduled_stop
        return (
            operation is not None
            and not operation.armed
            and self.journal.get("control", {}).get("ticket") == operation.ticket
            and payload == operation.stop.payload
        )

    # The native positive-write gate requires the completed arming phase of this live operation.
    def scheduled_stop_armed(self, ticket: str) -> bool:
        operation = self._scheduled_stop
        return operation is not None and operation.ticket == ticket and operation.armed

    # Install the reserved station profile; Accepted confirms receipt, not yet real-device execution or persistence.
    async def _cap(self, call: Call, limit: float, epoch: int, *, guard: Callable[[], None] | None = None) -> Frame:
        # Legacy commissioning and Stop callers share the result-aware verifier without changing their Frame API.
        async def result_call(action: str, payload: dict[str, Any]) -> Reply:
            return Reply(await call(action, payload))

        result = await self._cap_result(result_call, limit, epoch, guard=guard)
        if isinstance(result, CapPending):
            require_allowed(result.pending)
            raise AssertionError("pending cap did not stop the legacy caller")
        return result.frame

    # A normal source wait can stop preparation, the actual Set, or a later composite without erasing prior effects.
    async def _cap_result(
        self,
        call: ResultCall,
        limit: float,
        epoch: int,
        *,
        guard: Guard | None = None,
        release: ReleaseAttempt | None = None,
    ) -> Reply | CapPending:
        boot = self.boot()
        if limit > 0 and self.journal.phase.starting:
            raise DeniedError("initial native admission has not completed")
        if limit > 0 and boot is None and self.journal.phase.read().supervised:
            raise UnavailableError("positive station verification awaits a saved Boot")
        self._confirmed = None
        revision = self._revision
        ticket = self.journal.get("control", {}).get("ticket")
        desired = self.desired()

        # Boot may change on the same socket while a capability or composite RPC awaits its reply.
        def check() -> GateDecision:
            self._check(epoch)
            if guard is not None:
                decision = guard()
                if isinstance(decision, Pending):
                    return decision
            if boot != self.boot() or revision != self._revision:
                raise UnavailableError("device introduction changed during station verification")
            if self.journal.get("control", {}).get("ticket") != ticket or self.desired() != desired:
                raise ControlSupersededError("a newer local operation superseded station verification")
            return ALLOW

        try:
            choice = (
                await self.prepare_station(call, epoch)
                if self.prepare_station is not None
                else StationChoice("Relative", self.policy.local_stack_level)
            )
        except UnavailableError as error:
            if boot != self.boot() and revision != self._revision:
                raise RecoveryRequiredError("device introduction changed during capability discovery") from error
            raise
        if isinstance(choice, NotSent):
            return CapPending(choice.pending)
        decision = check()
        if isinstance(decision, Pending):
            return CapPending(decision)
        answer = await call(
            "SetChargingProfile",
            choice.payload(limit),
        )
        if isinstance(answer, NotSent):
            return CapPending(answer.pending)

        # Check that the actual Set reply still belongs to this ceiling before asking for its composite.
        def accept_profile() -> Pending | None:
            decision = check()
            if isinstance(decision, Pending):
                return decision
            accepted = answer.frame[0] == 3 and answer.frame[2].get("status") == "Accepted"
            if not accepted or (
                self.journal.phase.read().supervised
                and profile_status("SetChargingProfile", answer.frame) != "Accepted"
            ):
                raise UnavailableError("charger did not confirm the station ceiling")
            return None

        pending = self.peer.decide(accept_profile)
        if pending is not None:
            return CapPending(pending)
        verification = await self._verify_ceiling_result(call, limit, check, release=release)
        if verification is not None:
            return CapPending(verification)
        pending = self._confirm_ceiling(epoch, boot, limit, check)
        return CapPending(pending) if pending is not None else answer

    # Publish verified current only while both its wire result and its original owner still apply.
    def _confirm_ceiling(self, epoch: int, boot: str | None, limit: float, check: Guard) -> Pending | None:
        # Confirming zero is part of restrictive work.
        def confirm() -> Pending | None:
            pending = check()
            if isinstance(pending, Pending):
                return pending
            self._confirmed = (epoch, boot, limit)
            return None

        priority = CommandPriority.RESTRICT if limit == 0 else CommandPriority.NORMAL
        return self.peer.decide(confirm, priority=priority)

    # Keep the zero hold and leave retries to subsequent owner polls with fresh authority and native proof.
    async def verify_reconnect_zero(self, guard: Guard) -> Pending | None:
        # A read-only check still yields the wire to a new Pause or Stop before dispatch.
        async def read(action: str, payload: dict[str, Any]) -> CallResult:
            return await self.peer.call_result(action, payload, priority=1, check=guard)

        return await self._verify_ceiling_result(read, 0, guard, preflight=True)

    # Bind diagnostics and retry timing to this actual call, never to another worker's in-flight release.
    async def _verify_ceiling_result(
        self,
        call: ResultCall,
        limit: float,
        check: Guard,
        *,
        release: ReleaseAttempt | None = None,
        preflight: bool = False,
    ) -> Pending | None:
        timing = CompositeTiming()
        adaptive = False
        if preflight:
            self.release_timing = ReleaseTiming(preflight=timing)
        elif release is not None:
            if limit > 0:
                release.timing.positive = timing
                adaptive = release.preflight_timing_checked
            else:
                release.timing.rollback = timing
        loop = asyncio.get_running_loop()
        started = loop.time()
        try:
            pending = await self._read_composite(call, limit, check, timing, preflight, adaptive)
            if pending is not None:
                timing.outcome = "deferred"
            return pending
        finally:
            timing.elapsed_ms = round((loop.time() - started) * 1000)

    # Each composite and retry revalidates current ownership and may return an ordinary prerequisite as data.
    async def _read_composite(
        self, call: ResultCall, limit: float, check: Guard, timing: CompositeTiming, preflight: bool, adaptive: bool
    ) -> Pending | None:
        loop = asyncio.get_running_loop()
        retry_deadline: float | None = None
        priority = CommandPriority.RESTRICT if limit == 0 and not preflight else CommandPriority.NORMAL
        for attempt in range(3):
            decision = self.peer.decide(check) if preflight else check()
            if isinstance(decision, Pending):
                return decision
            if retry_deadline is not None and retry_deadline <= loop.time():
                timing.outcome = "deadline"
                raise UnavailableError("composite verification retry budget expired")
            timing.attempts += 1
            timing.outcome = "unconfirmed"
            if retry_deadline is None:
                verification = await call("GetCompositeSchedule", commands.get_composite_schedule(1, 60))
            else:
                try:
                    async with asyncio.timeout_at(retry_deadline):
                        verification = await call("GetCompositeSchedule", commands.get_composite_schedule(1, 60))
                except TimeoutError:
                    timing.outcome = "deadline"
                    raise UnavailableError("composite verification retry budget expired") from None
            completed_at = self.composite_clock()
            if isinstance(verification, NotSent):
                return verification.pending
            # A busy event loop can resume the read before scheduling its already-due timeout callback.
            if adaptive and retry_deadline is not None and loop.time() >= retry_deadline:
                timing.outcome = "deadline"
                raise UnavailableError("composite verification retry budget expired")
            source = self.composite_clock_source()
            timing.clock_source = source if source in ("synchronized", "holdover", "unverified") else "unknown"

            # Use the schedule and exact owner together, with the receipt time captured before the decision.
            def accept_composite(verification: Reply) -> Pending | None:
                decision = check()
                if isinstance(decision, Pending):
                    return decision
                try:
                    verify_composite(verification.frame, limit, completed_at, timing=timing)
                except CompositeCoverageError as error:
                    timing.outcome = "future" if isinstance(error, FutureScheduleError) else "expired"
                    self.composite_time_outside_coverage = True
                    raise
                except ExcessiveCompositeError:
                    timing.outcome = "excessive"
                    raise
                except UnavailableError, DeniedError:
                    timing.outcome = "invalid"
                    raise
                timing.outcome = "verified"
                self.composite_time_outside_coverage = False
                return None

            try:
                return self.peer.decide(lambda: accept_composite(verification), priority=priority)
            except FutureScheduleError as error:
                if preflight:
                    raise
                if error.ahead_seconds > 1 or attempt == 2:
                    raise UnavailableError("composite schedule remains outside present coverage") from None
                if retry_deadline is None:
                    retry_deadline = loop.time() + COMPOSITE_RETRY_SECONDS
                wait = 0.25
                if adaptive and attempt == 1:
                    # Extend only when the one-second budget still leaves 200 ms for the last fresh read.
                    room = retry_deadline - loop.time() - 0.2
                    wait = max(wait, min(0.55, error.ahead_seconds + 0.025, room))
                wait_until = min(loop.time() + wait, retry_deadline)
                while loop.time() < wait_until:
                    decision = check()
                    if isinstance(decision, Pending):
                        return decision
                    await asyncio.sleep(min(0.025, max(0, wait_until - loop.time())))
                decision = check()
                if isinstance(decision, Pending):
                    return decision
        raise UnavailableError("composite schedule remains outside present coverage")

    # Establish or restore the desired ceiling before a start, native plan or new authenticated connection is used.
    async def ensure_ceiling(self, *, guard: Callable[[], None] | None = None, request_id: str | None = None) -> None:
        if guard is not None:
            guard()
        phase = self.journal.phase.read()
        recovery_hold = phase.held and self.journal.get("control", {}).get("inhibit")
        if not phase.legacy_active and not recovery_hold:
            raise UnavailableError("trial ceiling reapplication is disabled outside active mode")
        if self.ready:
            return
        epoch = self.epoch()
        boot = self.boot()
        limit = self.desired()
        if boot is None and phase.supervised:
            raise UnavailableError("station verification awaits a saved Boot")
        ticket = self.journal.get("control", {}).get("ticket")

        # Capability reads may await a peer; a newer Stop or lower desired limit must win before the eventual write.
        def check() -> GateDecision:
            self._check(epoch)
            if guard is not None:
                guard()
            if boot != self.boot():
                raise UnavailableError("station verification belongs to an earlier Boot")
            if self.desired() != limit or self.journal.get("control", {}).get("ticket") != ticket:
                raise ControlSupersededError("desired ceiling changed during preparation")
            return ALLOW

        scope = (
            self.journal.outcomes.owner_scope(request_id, ticket, boot) if request_id is not None and ticket else None
        )
        async with self.peer.sequence_results(0 if limit == 0 else 1, check, owner_scope=scope) as call:
            check()
            if self.ready:
                return
            if self.ceiling_needs_recheck() and self.require_retained_station is not None:
                if limit == 0:
                    await self.require_retained_station(limit)
                else:
                    try:
                        await self.peer.wait_for_validation(self.require_retained_station(limit), preemptible=True)
                    except ValidationPreemptedError:
                        check()  # An accepted Pause has superseded this positive operation's owner.
                        raise
                try:
                    pending = await self._verify_ceiling_result(call, limit, check)
                except ExcessiveCompositeError:
                    if self.retained_ceiling_exceeded is not None:
                        self.peer.decide(self.retained_ceiling_exceeded, priority=CommandPriority.RESTRICT)
                    raise
                if pending is None:
                    pending = self._confirm_ceiling(epoch, boot, limit, check)
                if pending is not None:
                    require_allowed(pending)
            else:
                result = await self._cap_result(call, limit, epoch, guard=check)
                if isinstance(result, CapPending):
                    require_allowed(result.pending)

    # A positive slider update cannot silently release an explicit zero-current hold.
    async def set_limit(
        self,
        value: Any,
        *,
        guard: Callable[[], None] | None = None,
        shared: bool = False,
        on_restrictive_claim: Callable[[str | None, str], None] | None = None,
        on_claim: Callable[[str], None] | None = None,
        request_id: str | None = None,
    ) -> Frame:
        return await self._owned(
            self._set_limit(
                value,
                guard=guard,
                shared=shared,
                on_restrictive_claim=on_restrictive_claim,
                on_claim=on_claim,
                request_id=request_id,
            )
        )

    # Keep the complete claimed slider operation alive independently of an individual API client.
    async def _set_limit(
        self,
        value: Any,
        *,
        guard: Callable[[], None] | None = None,
        shared: bool = False,
        on_restrictive_claim: Callable[[str | None, str], None] | None = None,
        on_claim: Callable[[str], None] | None = None,
        request_id: str | None = None,
    ) -> Frame:
        limit = self.decisions.bounded_current_limit(value)
        priority = CommandPriority.RESTRICT if limit == 0 else CommandPriority.NORMAL

        epoch, ticket = self.peer.decide(
            lambda: self.decisions.claim_current_limit(limit, guard, on_restrictive_claim, on_claim), priority=priority
        )

        # The managed selector retains app authority only while its durable request generation still matches.
        def check() -> None:
            self._check(epoch, ticket)
            if guard is not None:
                guard()

        scope = self.journal.outcomes.owner_scope(request_id, ticket, self.boot())
        async with self.peer.sequence(
            0 if limit == 0 else 1, check, owner_scope=scope, late_reply_action="SetChargingProfile"
        ) as call:
            answer = await self._cap(call, limit, epoch)

        self.peer.decide(lambda: self.decisions.complete_current_limit(ticket, check, shared), priority=priority)
        return answer

    # Expose the Stop owner's outcome to existing local callers.
    def stop_acknowledged(self, local: int | None, *, protective: bool = False) -> bool:
        return self.decisions.stop_acknowledged(local, protective=protective)

    # Keep native and timed callers on the same Stop decision.
    def stop_work_needed(
        self, local: int | None, *, station_absent: bool = False, station_flowing: Callable[[], bool] | None = None
    ) -> bool:
        return self.decisions.stop_work_needed(local, station_absent=station_absent, station_flowing=station_flowing)

    # Pause first, then stop only the known session, without allowing queued cloud traffic between them.
    async def stop(
        self,
        *,
        expected_local: int | None = None,
        guard: Callable[[], None] | None = None,
        station_absent: bool = False,
        station_flowing: Callable[[], bool] | None = None,
        prove_stop: ProveStop | None = None,
        on_claim: Callable[[str], None] | None = None,
        on_claimed: Callable[[], None] | None = None,
        owner: tuple[object, ...] | None = None,
        priority: CommandPriority = CommandPriority.RESTRICT,
        request_id: str | None = None,
        stop_zero: StopZeroEvidence | None = None,
    ) -> Frame:
        claim = partial(
            self._claim_stop,
            expected_local,
            guard,
            station_absent,
            station_flowing,
            prove_stop,
            on_claim,
            on_claimed,
            owner,
            request_id,
            stop_zero,
        )
        task = claim() if self.command_processor is None else await self.command_processor.run(claim, priority=priority)
        return await asyncio.shield(task)

    # Reserve the exact Stop and its child together before yielding to another command or a charger report.
    def _claim_stop(
        self,
        expected_local: int | None,
        guard: Callable[[], None] | None,
        station_absent: bool,
        station_flowing: Callable[[], bool] | None,
        prove_stop: ProveStop | None,
        on_claim: Callable[[str], None] | None,
        on_claimed: Callable[[], None] | None,
        owner: tuple[object, ...] | None,
        request_id: str | None,
        stop_zero: StopZeroEvidence | None,
    ) -> asyncio.Task[Frame]:
        if station_absent and (expected_local is None or guard is None):
            raise RecoveryRequiredError("an absent station ceiling permits only an independently guarded Stop")
        if guard is not None:
            guard()
        active = self.journal.active()
        if expected_local is not None and active not in (None, expected_local):
            raise RecoveryRequiredError("scheduled Stop no longer owns the active transaction")
        key = (
            owner
            if owner is not None
            else (
                "unscoped",
                self.epoch(),
                self.boot(),
                active,
                expected_local,
                guard,
                station_absent,
                station_flowing,
                prove_stop,
                on_claim,
                on_claimed,
                request_id,
                stop_zero,
            )
        )
        previous = self.journal.get("control", {})
        if (
            self._stopping is None
            or self._stopping.done()
            or previous.get("ticket") != self._stop_ticket
            or key != self._stop_owner
        ):
            previous_stop_ticket, committed = self._stop_ticket, False
            try:
                # Synchronous guards may bind the claim; both durable facts must commit before a child can send.
                with self.journal.atomic():
                    epoch, ticket = self._claim(True, stopping=True)
                    self._stop_ticket = ticket
                    if on_claim is not None:
                        on_claim(ticket)
                    if guard is not None:
                        guard()
                committed = True
            finally:
                if not committed:
                    self._stop_ticket = previous_stop_ticket
            if on_claimed is not None:
                on_claimed()
            self._stop_owner = key
            self._stopping = self._launch(
                self._stop(
                    epoch,
                    ticket,
                    self.boot(),
                    previous.get("start_pending", False),
                    expected_local,
                    guard,
                    station_absent,
                    station_flowing,
                    prove_stop,
                    request_id,
                    stop_zero,
                )
            )
        return self._stopping

    # Finish the zero-current hold and known-session stop even if the initiating client disconnects.
    async def _stop(
        self,
        epoch: int,
        ticket: str,
        boot: str | None,
        pending_start: bool,
        expected_local: int | None = None,
        guard: Callable[[], None] | None = None,
        station_absent: bool = False,
        station_flowing: Callable[[], bool] | None = None,
        prove_stop: ProveStop | None = None,
        request_id: str | None = None,
        stop_zero: StopZeroEvidence | None = None,
    ) -> Frame:
        stop_guard: Callable[[], None] | None = None

        # Recheck generation and optional scoped authority at each physical RPC.
        def check() -> None:
            self._check(epoch, ticket)
            if guard is not None:
                guard()
            if stop_guard is not None:
                stop_guard()

        cap_error: UnavailableError | StationZeroStorageError | None = None
        answer: Frame | None = None
        local: int | None = None
        observed_flowing = station_flowing

        # A fresh nonzero measurement can contradict an otherwise confirmed station limit after Boot.
        def protective() -> bool:
            return cap_error is not None or observed_flowing is not None and observed_flowing()

        # Recheck real closure and any matched prior reply in the final queued send decision.
        def dispatch_stop(action: str) -> None:
            if action == "RemoteStopTransaction" and local is not None:
                if not self.decisions.authorize_local_send(
                    local,
                    boot,
                    ticket,
                    protective=protective(),
                    zero_verified=stop_zero is not None and stop_zero.stop_zero_verified(local),
                ):
                    raise _StopAlreadyHandledError

        scope = self.journal.outcomes.owner_scope(request_id, ticket, boot)
        async with self.peer.sequence(
            0, check, on_dispatch=dispatch_stop, owner_scope=scope, late_reply_action="RemoteStopTransaction"
        ) as call:
            if station_absent:
                cap_error = UnavailableError("the missing station ceiling cannot establish a zero hold")
            else:
                try:
                    answer = await self._cap(call, 0, epoch)
                except StationZeroStorageError as error:
                    # The station write can fail separately from the committed, independently proved Stop.
                    if expected_local is None or self.journal.db.in_transaction or guard is None and prove_stop is None:
                        raise
                    check()
                    cap_error = error
                except (UnavailableError, DeniedError, RecoveryRequiredError) as error:
                    self._check(epoch, ticket)
                    cap_error = (
                        error
                        if isinstance(error, UnavailableError)
                        else UnavailableError("station hold could not be confirmed")
                    )
            active = self.journal.active()
            # Managed shutdown pins the first attempt's transaction, then handles any newly reported Start.
            if active == expected_local or expected_local is None and prove_stop is None:
                local = active
            if local is not None:
                if prove_stop is not None:
                    awaiting_report = self.peer.decide(
                        lambda: self.journal.outcomes.awaits_stop_report(local), priority=CommandPriority.RESTRICT
                    )
                    proof = await prove_stop(local, cap_error is not None, awaiting_report)
                    stop_guard = proof.check
                    observed_flowing = proof.flowing
                if stop_zero is not None and not protective() and self.decisions.stop_wait_needs_zero_check(local):
                    await stop_zero.refresh_stop_zero(local)
            if local is not None and self.decisions.stop_needed(
                local,
                protective=protective(),
                zero_verified=stop_zero is not None and stop_zero.stop_zero_verified(local),
            ):
                try:
                    stop_answer = await call("RemoteStopTransaction", commands.remote_stop_transaction(local))
                except _StopAlreadyHandledError:
                    stop_guard = None
                except UnavailableError as error:
                    if cap_error is not None:
                        raise cap_error from error
                    raise StopReplyUnconfirmedError("transaction stop reply was unavailable") from error
                else:
                    wire = scope.wires.get(stop_answer[1])
                    if wire is None or wire.reply != "Accepted":
                        if cap_error is not None:
                            raise cap_error
                        if wire is not None and wire.reply == "Rejected":
                            raise StopReplyRejectedError("transaction stop was rejected")
                        raise StopReplyUnconfirmedError("transaction stop was not confirmed")
                    # The StopTransaction report may already have closed this session.
                    stop_guard = None
                    self.peer.decide(check, priority=CommandPriority.RESTRICT)
                    answer = stop_answer
            if cap_error is not None:
                raise cap_error
        assert answer is not None
        self.peer.decide(
            lambda: self._complete(ticket, uncertain=bool(pending_start)), priority=CommandPriority.RESTRICT
        )
        return answer

    # Keep any previous lower ceiling; a rejected or uncertain start reasserts zero before returning failure.
    async def start(self, tag: str) -> Frame:
        return await self._owned(self._start(tag))

    # Managed parents consume wire acceptance and publication separately after the owned child finishes.
    async def start_managed_result(
        self,
        tag: str,
        guard: Callable[[], None],
        *,
        request_id: str | None = None,
        on_prepared: Callable[[], None] | None = None,
        scope_guard: Callable[[], None] | None = None,
        scope: CloudAttemptScope | None = None,
        handoff: StartHandoff | None = None,
        prepare_cutoff: PrepareScheduledStop | None = None,
    ) -> OwnedStartResult:
        if self.policy.allow_local_start or not 6 <= self.policy.max_current_a <= 32:
            raise DeniedError("managed Start requires the restricted installation policy")
        attempt = StartAttempt()
        try:
            await self._owned(
                self._start_owned(
                    tag, guard, request_id, on_prepared, scope_guard, scope, handoff, prepare_cutoff, attempt
                )
            )
        except DeniedError, SecurityError, RecoveryRequiredError, UnavailableError, TimeoutError, sqlite3.Error:
            if not attempt.finished:
                raise
        return attempt.result()

    # The child retains the publisher and actual reply even after cancellation of its parent waiter.
    async def _start_owned(
        self,
        tag: str,
        guard: Callable[[], None],
        request_id: str | None,
        on_prepared: Callable[[], None] | None,
        scope_guard: Callable[[], None] | None,
        scope: CloudAttemptScope | None,
        handoff: StartHandoff | None,
        prepare_cutoff: PrepareScheduledStop | None,
        attempt: StartAttempt,
    ) -> Frame:
        try:
            return await self._start(
                tag,
                guard=guard,
                shared=True,
                request_id=request_id,
                on_prepared=on_prepared,
                scope_guard=scope_guard,
                scope=scope,
                handoff=handoff,
                prepare_cutoff=prepare_cutoff,
                attempt=attempt,
            )
        finally:
            attempt.failure = sys.exception()
            attempt.finished = True

    # A claimed start either completes its bounded sequence or reasserts the physical hold on failure.
    async def _start(
        self,
        tag: str,
        *,
        guard: Callable[[], None] | None = None,
        shared: bool = False,
        request_id: str | None = None,
        on_prepared: Callable[[], None] | None = None,
        scope_guard: Callable[[], None] | None = None,
        scope: CloudAttemptScope | None = None,
        handoff: StartHandoff | None = None,
        prepare_cutoff: PrepareScheduledStop | None = None,
        attempt: StartAttempt | None = None,
    ) -> Frame:
        epoch, ticket, previous = self.peer.decide(
            lambda: self.decisions.claim_local_start(tag, guard, scope_guard, request_id, on_prepared)
        )
        boot = self.boot()
        restoring_zero = False
        scheduled_stop: ScheduledStop | None = None

        # Positive permission may be revoked; the same exact ticket and Boot still permit its restrictive rollback.
        def check() -> None:
            self._check(epoch, ticket)
            if scope_guard is not None:
                scope_guard()
            if not restoring_zero:
                self.decisions.require_local_start(tag, boot, guard, request_id)
                if prepare_cutoff is not None and self.journal.get("control", {}).get("inhibit") is not True:
                    raise RecoveryRequiredError("the scheduled Start lost its zero hold")
                if scheduled_stop is not None:
                    scheduled_stop.guard()

        # The wire witness is marked before the transport can send this Start.
        def dispatch(action: str) -> None:
            if action == "RemoteStartTransaction":
                self.decisions.issue_local_start(ticket)
                if attempt is not None:
                    attempt.remote_start_dispatched = True

        # This boundary follows actual transport send completion, which is later than the durable issued marker.
        def sent(action: str) -> None:
            if action == "RemoteStartTransaction":
                self.observe_incident("start_sent", request_id, ticket)

        # Receipt recording precedes fallible resource/result publication and never claims observed charging.
        def received(action: str, frame: Frame) -> None:
            if action != "RemoteStartTransaction":
                return
            if attempt is not None:
                attempt.answer = frame
            status = transaction_reply_status(frame)
            try:
                if status is not None:
                    self.journal.starts.record_reply_status(ticket, status, request_id=request_id)
            except sqlite3.Error:
                if self.journal.db.in_transaction:
                    raise
            if self.incident_observer is None or request_id is None:
                return
            if frame[0] == 4:
                reply: ObservedReply = "call_error"
            elif status == "Accepted":
                reply = "accepted"
            elif status == "Rejected":
                reply = "rejected"
            else:
                reply = "other"
            self.observe_incident("start_reply", request_id, ticket, reply)

        # A rollback held by this ticket cannot wait behind another queued restrictive call.
        def restricting() -> bool:
            return restoring_zero

        async with self.peer.sequence(
            1,
            check,
            on_dispatch=dispatch,
            restricting=restricting,
            on_receive=received,
            on_sent=sent,
            late_reply_action="RemoteStartTransaction",
            owner_scope=self.journal.outcomes.owner_scope(request_id, ticket, boot),
        ) as call:
            try:
                limit = number(previous.get("resume_limit", self._resume_default), self.policy.max_current_a)
                if prepare_cutoff is None:
                    await self._cap(call, limit, epoch)

                self.peer.decide(
                    lambda: self.decisions.arm_local_start(ticket, check, held_at_zero=prepare_cutoff is not None)
                )
                answer = await call("RemoteStartTransaction", commands.remote_start_transaction(tag, 1))
                if prepare_cutoff is not None:
                    if transaction_reply_status(answer) != "Accepted":
                        raise UnavailableError("transaction start was not confirmed")
                    stop = scheduled_stop = await prepare_cutoff(ticket)
                    operation = self._scheduled_stop = _ScheduledStopOperation(ticket, stop)
                    timer_reply = await call("DataTransfer", stop.payload)
                    if timer_reply[0] != 3 or timer_reply[2] != {"status": "Accepted", "data": ""}:
                        raise UnavailableError("the exact scheduled cutoff was not accepted")

                    # Release follows the current timer receipt's durable commit.
                    def record_cutoff() -> None:
                        check()
                        stop.record(timer_reply)
                        operation.armed = True

                    self.peer.decide(record_cutoff)
                    await self._cap(call, limit, epoch)

                # Save the wire fact first, then grant control only if the same owner can still publish.
                def settle(answer: Frame) -> None:
                    if attempt is not None:
                        attempt.answer = answer
                    status = transaction_reply_status(answer)
                    accepted = status is not None and self.journal.starts.record_reply_status(
                        ticket, status, request_id=request_id
                    )
                    context = (
                        None
                        if scope is None or handoff is None
                        else StartHandoffContext(request_id, ticket, scope, self._revision, fingerprint(tag.casefold()))
                    )
                    publication = self.decisions.complete_local_start(
                        ticket, accepted, check, shared, handoff, context, release_held_start=scheduled_stop is not None
                    )
                    if attempt is not None and publication is not None:
                        attempt.publication = publication

                self.peer.decide(lambda: settle(answer))
            except UnavailableError, DeniedError, RecoveryRequiredError, SecurityError, TimeoutError, sqlite3.Error:
                # A failed Start can restore only the zero hold owned by its original ticket.
                def hold() -> None:
                    nonlocal restoring_zero
                    retire_unsent_local_start(self.journal, ticket)
                    self._complete(ticket, inhibit=True)
                    self._check(epoch, ticket)
                    restoring_zero = True

                self.peer.decide(hold, priority=CommandPriority.RESTRICT)
                await self._cap(call, 0, epoch)

                # Retain verification only for the attempt whose rollback completed.
                def confirm_rollback() -> None:
                    check()
                    if attempt is not None:
                        attempt.zero_verified = True

                self.peer.decide(confirm_rollback, priority=CommandPriority.RESTRICT)
                raise
            finally:
                if self._scheduled_stop is not None and self._scheduled_stop.ticket == ticket:
                    self._scheduled_stop = None
        return answer

    # Releasing local ownership is a physical operation, never removal of the station safety profile.
    async def release(self, acknowledge_uncertainty: bool = False) -> None:
        pending = await self._owned(self._release_owned(acknowledge_uncertainty, None, None, None, None))
        require_allowed(pending)

    # The managed coordinator consumes the completed child result, never a guessed exception-chain outcome.
    async def release_result(
        self,
        attempt: ReleaseAttempt,
        *,
        guard: Guard,
        context: AbstractContextManager[None],
        rollback_guard: Callable[[], None],
        handoff: ReleaseHandoff,
    ) -> OwnedReleaseResult:
        try:
            await self._owned(self._release_owned(False, guard, attempt, context, rollback_guard, handoff))
        except DeniedError, SecurityError, RecoveryRequiredError, UnavailableError, sqlite3.Error:
            if not attempt.finished:
                raise
        return attempt.result()

    # Completion and guard lifetime belong to this shielded child, including its rollback and cancellation cleanup.
    async def _release_owned(
        self,
        acknowledge_uncertainty: bool,
        guard: Guard | None,
        attempt: ReleaseAttempt | None,
        context: AbstractContextManager[None] | None,
        rollback_guard: Callable[[], None] | None,
        handoff: ReleaseHandoff | None = None,
    ) -> Pending | None:
        try:
            if self.release_attempt is not None:
                raise RecoveryRequiredError("another owned release is still running")
            with context if context is not None else nullcontext():
                if attempt is not None:
                    self.release_attempt = attempt
                    if attempt.preflight_timing_checked:
                        attempt.timing.preflight = self.release_timing.preflight
                    self.release_timing = attempt.timing
                pending = await self._release(
                    acknowledge_uncertainty, guard, rollback_guard, attempt=attempt, handoff=handoff
                )
                if attempt is not None:
                    attempt.pending = pending
                return pending
        finally:
            if attempt is not None:
                attempt.failure = sys.exception()
                attempt.failure_kind = failure_kind(attempt.failure)
                attempt.cancelled = isinstance(attempt.failure, asyncio.CancelledError)
                attempt.cleanup_failed = attempt.failure is not None and attempt.failure is not attempt.positive_failure
                attempt.finished = True
                if self.release_attempt is attempt:
                    self.release_attempt = None

    # Retire an unsent release's claim without replacing any observations or the newer owner's control.
    def retry_unsent_release(self) -> None:
        if self._unsent_release is None:
            return
        ticket, previous = self._unsent_release
        j = self.journal
        try:
            with j.atomic():
                j.control.retire_unsent_claim(ticket, previous)
        except sqlite3.Error:
            if j.db.in_transaction:
                raise
            return
        self._unsent_release = None

    # A failed physical release reinstalls zero instead of retaining only a misleading software hold.
    async def _release(
        self,
        acknowledge_uncertainty: bool,
        guard: Guard | None = None,
        rollback_guard: Callable[[], None] | None = None,
        *,
        attempt: ReleaseAttempt | None = None,
        handoff: ReleaseHandoff | None = None,
    ) -> Pending | None:
        # The wire executor retains this worker's ticket until it retires.
        def claim() -> tuple[int, str, dict[str, Any]] | Pending:
            claimed = self.decisions.claim_release(acknowledge_uncertainty, guard, rollback_guard, attempt)
            if not isinstance(claimed, Pending):
                self._release_ticket = claimed[1]
            return claimed

        claimed = self.peer.decide(claim)
        if isinstance(claimed, Pending):
            return claimed
        epoch, ticket, previous = claimed
        try:
            restoring_zero = False

            # The positive guard can revoke release; the same ticket and Boot still authorize rollback to zero.
            def check() -> GateDecision | None:
                self._check(epoch, ticket)
                if rollback_guard is not None:
                    rollback_guard()
                if not restoring_zero and guard is not None:
                    return guard()
                return ALLOW

            # Record possible physical effects at actual sender invocation and retain them through later reads.
            def dispatched(action: str) -> None:
                if attempt is not None and action == "SetChargingProfile":
                    if restoring_zero:
                        attempt.zero_may_have_dispatched = True
                    else:
                        attempt.positive_may_have_dispatched = True

            scope = self.journal.outcomes.owner_scope(
                attempt.request_id if attempt is not None else None, ticket, self.boot()
            )
            if attempt is not None:
                attempt.wires = scope

            # Finish the original guarded rollback to zero before handing the gate to its next owner.
            def restricting() -> bool:
                return restoring_zero

            async with self.peer.sequence_results(
                1,
                check,
                on_dispatch=dispatched,
                restricting=restricting,
                owner_scope=scope,
                late_reply_action="SetChargingProfile",
            ) as call:
                # Both failure and pending rollback retain the same ticket, Boot and observed zero sequence.
                async def rollback_zero() -> None:
                    # Only the current ticket may withdraw positive control before the zero write.
                    def hold() -> None:
                        nonlocal restoring_zero
                        self.decisions.begin_release_rollback(epoch, ticket)
                        restoring_zero = True

                    self.peer.decide(hold, priority=CommandPriority.RESTRICT)
                    rollback = await self._cap_result(call, 0, epoch, release=attempt)
                    if isinstance(rollback, CapPending):
                        raise RecoveryRequiredError("owned release rollback did not reach verified zero")

                    # Own and publish this rollback's actual verified zero.
                    def confirm_zero() -> None:
                        check()
                        if attempt is not None:
                            attempt.zero_confirmed = True

                    self.peer.decide(confirm_zero, priority=CommandPriority.RESTRICT)

                try:
                    result = await self._cap_result(
                        call,
                        number(previous.get("resume_limit", self._resume_default), self.policy.max_current_a),
                        epoch,
                        guard=check if attempt is not None and attempt.preflight_timing_checked else None,
                        release=attempt,
                    )

                    pending = self.peer.decide(
                        lambda: self.decisions.complete_release(ticket, check, result, attempt, handoff)
                    )
                    if pending is None:
                        return None
                except (UnavailableError, DeniedError, RecoveryRequiredError, SecurityError, sqlite3.Error) as error:
                    if attempt is not None:
                        attempt.positive_failure = error
                        attempt.initial_failure_kind = failure_kind(error)
                        if not attempt.positive_may_have_dispatched and rollback_guard is not None:
                            try:
                                rollback_guard()
                            except UnavailableError as retired:
                                self._unsent_release = ticket, previous
                                self.peer.decide(self.retry_unsent_release, priority=CommandPriority.RESTRICT)
                                return Pending(Prerequisite.SUPERSEDED, "release Boot changed before dispatch", retired)
                    await rollback_zero()
                    if (
                        attempt is not None
                        and isinstance(error, ValidationPreemptedError)
                        and not attempt.positive_may_have_dispatched
                    ):
                        return Pending(Prerequisite.SUPERSEDED, "restrictive work preceded release dispatch", error)
                    if attempt is None and isinstance(error, ReleaseDeferredError):
                        # A deferred legacy release still settles only its own verified zero.
                        def settle_deferred() -> None:
                            check()
                            self._complete(ticket, uncertain=False)

                        self.peer.decide(settle_deferred, priority=CommandPriority.RESTRICT)
                    raise
                await rollback_zero()
                return pending
        finally:
            if self._release_ticket == ticket:
                self._release_ticket = None
