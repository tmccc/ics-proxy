# Modified for the standalone iCS proxy repository.
"""Explicit connected commissioning under an independently verified persistent native six-ampere limit."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from typing import Any

from .. import commands
from ..constants import HUB_PROFILE_ID, MANAGED_DEFAULT_CURRENT_A
from ..frames import Frame
from .command_processor import CommandPriority
from .connection_scope import (
    ConnectionLineage,
    ControlScope,
    control_scope_matches,
    current_control_scope,
    current_scope,
)
from .gateway import Gateway
from .ics import is_safe_transaction_query
from .local_control import local_start_receipt
from .malformed_stop_recovery import recover_malformed_stop
from .managed_current import managed_current_ceiling
from .managed_intent import OWNER_PAUSE, decode_intent, decode_pause_claim
from .managed_native_repair import NativeRepairAudits, RepairAttempt
from .managed_records import CurrentFailureReason
from .native_bounded import (
    MANAGED_RESTORE_INTENT,
    NativeBoundedSpec,
    NativeReadinessError,
    _require_ready,
    readiness_decision,
)
from .native_faults import (
    MeasuredValues,
    NativeContentError,
    NativeSessionClosedDuringAuditError,
    _NativeMeasurementError,
)
from .native_history import MissingOriginalHistoryError, audit_history, inspect_history
from .native_http import NativeTransportUnavailableError
from .policy import DeniedError
from .recovery_contracts import ALLOW, GateDecision, Guard, Pending, Prerequisite, require_allowed
from .rpc import IntroductionDeferredError, UnavailableError
from .schedule_clock import host_boottime
from .security import SecurityError, StaleEvidenceError
from .session_closure import observe_closure
from .station import StationChoice
from .store import RecoveryRequiredError, StationZeroStorageError, encoded, fingerprint
from .trial_allocation import initialize_allocation, verify_initial_history
from .trial_evidence import Resource, profile_projection
from .trial_handover_evidence import HandoverEvidence, ObserveHandover
from .trial_resources import ResourceBook
from .trial_rollback import require_lifecycle_idle

NativePatch = Callable[[dict[str, Any], HandoverEvidence], Awaitable[None]]


class AuditSupersededError(UnavailableError):
    """The independently read snapshot straddled a change to the journal's control or lifecycle authority."""


class NativeSessionPendingError(RecoveryRequiredError):
    """Native and local lifecycle evidence must converge without adopting or stopping an unknown session."""


class NativeBoundedHandover:
    """Bounded charging uses the charger's independently observed configuration and lifecycle."""

    # The explicit immutable specification and ordinary ledger bind this mode independently of vehicle permission.
    def __init__(
        self,
        gateway: Gateway,
        book: ResourceBook,
        observe: ObserveHandover,
        spec: NativeBoundedSpec,
        choice: StationChoice,
        *,
        observe_profiles: Callable[[], Awaitable[tuple[Resource, ...]]],
        allow_unplugged: bool = False,
    ) -> None:
        if type(allow_unplugged) is not bool or allow_unplugged and gateway.policy.allow_local_start:
            raise SecurityError("unplugged native monitoring requires disabled local Start")
        self.gateway, self.book, self.observe, self.spec, self.choice = gateway, book, observe, spec, choice
        self.observe_profiles = observe_profiles
        self.command_source_observer: Callable[[HandoverEvidence], None] | None = None
        self.ordinary_source_observer: Callable[[HandoverEvidence], None] | None = None
        self.allow_unplugged = allow_unplugged
        self.repair_audits: NativeRepairAudits | None = None
        self.lock = asyncio.Lock()
        self.last_verified_at = 0.0
        self.read_sequence = 0
        self.last_resolved_read = 0
        self._stop_sample: tuple[int, ControlScope, HandoverEvidence] | None = None
        self._full_read_lifecycle: tuple[int, tuple[int, int | None]] | None = None
        self.observation_listener: Callable[[HandoverEvidence], None] | None = None
        self.continuation_guard: Callable[[HandoverEvidence, int], GateDecision] | None = None
        self.recovery_zero_only: Callable[[], bool] | None = None
        self.stop_after_introduction: Callable[[Callable[[], bool]], Awaitable[Frame]] = gateway.stop
        self.stop_missing_station: Callable[[], Awaitable[None]] | None = None
        self.positive_guard: Callable[[HandoverEvidence], GateDecision] | None = None
        self.audited_epoch: int | None = None
        self._introductions: set[object] = set()
        self.introduction_service_pending: Callable[[], bool] | None = None
        self.introduced_epoch: int | None = None
        self.introduced_revision: int | None = None
        self.introduction_lineage: ConnectionLineage | None = None
        self.acknowledged_lineage: ConnectionLineage | None = None
        if fingerprint(spec.original_configuration) != book.baseline.configuration_digest:
            raise SecurityError("native bounded mode requires the exact original full configuration")
        saved = gateway.journal.get("native_bounded_handover")
        if saved and saved.get("spec") != spec.value():
            raise SecurityError("native bounded specification changed across process replacement")
        if not saved and gateway.journal.phase.read().value != "prepared":
            raise RecoveryRequiredError("an existing ordinary journal cannot acquire connected admission")

    # Only a recent verified native observation on the current Boot is a live guarantee.
    def status(self) -> dict[str, Any]:
        state = self.gateway.journal.get("native_bounded_handover", {})
        latest = self._stop_sample
        return {
            "configured": True,
            "stage": state.get("stage", "not_admitted"),
            "target_native_limit_a": managed_current_ceiling(self.gateway.journal, self.spec),
            "native_limit_freshly_verified": (
                latest is not None
                and latest[0] == self.last_resolved_read
                and control_scope_matches(self.gateway, latest[1])
                and latest[2].physical.observed_at == self.last_verified_at
                and latest[2].is_fresh(5)
            ),
            "vehicle_pause_asserted": False,
            "restoration_pending": state.get("stage") != "complete",
            "complete": state.get("stage") == "complete",
            "fault": state.get("fault"),
        }

    # Save each stage before its external effect; restart never turns an old observation into fresh authority.
    def save(self, stage: str, **values: Any) -> None:
        journal = self.gateway.journal
        state = journal.get("native_bounded_handover", {})
        journal.put(
            "native_bounded_handover",
            {
                **state,
                **values,
                "stage": stage,
                "spec": self.spec.value(),
                "generation": state.get("generation", 0) + 1,
            },
        )

    # Local changes invalidate a native read even when the charger returned a complete, individually valid body.
    def authority(self, *, include_observed_digests: bool = True) -> str:
        return fingerprint(self._authority_state(include_observed_digests=include_observed_digests))

    # Capture the connection, control and journal facts that can supersede an in-flight audit.
    def _authority_state(self, *, include_observed_digests: bool) -> dict[str, Any]:
        gateway, journal = self.gateway, self.gateway.journal
        # A report checks the latest observed digest against its sample at commit. Its ownership uses the receipt.
        resources = journal.db.execute(
            "SELECT * FROM trial_resources ORDER BY key"
            if include_observed_digests
            else "SELECT key, desired, confirmed, state FROM trial_resources ORDER BY key"
        )
        return {
            "epoch": gateway._charger_epoch,
            "boot_observation": gateway.boot_observation,
            "revision": gateway.controls._revision,
            "phase": journal.phase.read().value,
            "control": journal.get("control"),
            "lifecycle": journal.lifecycle_position(),
            "boot": journal.get("boot"),
            "binding": journal.get("trial_binding"),
            "grant": journal.get("vendor_start_grant"),
            "state": journal.get("native_bounded_handover"),
            "current_capability": journal.get("managed_current_capability"),
            "ordinary_recovery": journal.get("managed_ordinary_recovery"),
            "resources": [tuple(row) for row in resources],
        }

    # First listener recovery may still observe the exact original configuration before the route switch.
    def initial_listener_route(self, native: HandoverEvidence) -> str:
        return "original" if encoded(native.configuration) == encoded(self.spec.configuration("original")) else "trial"

    # Read rich native evidence under current authority; eligible repair audits are fenced before observation.
    async def read(
        self,
        route: str = "trial",
        closed: bool = False,
        *,
        owned: bool = False,
        initial: bool = False,
        closing_local: int | None = None,
        selected_current: int | None = None,
        stop_only: bool = False,
        allow_original_route: bool = False,
    ) -> HandoverEvidence:
        result = await self._read(
            route,
            closed,
            owned=owned,
            initial=initial,
            closing_local=closing_local,
            selected_current=selected_current,
            stop_only=stop_only,
            allow_original_route=allow_original_route,
        )
        if isinstance(result, Pending):
            raise AssertionError("legacy native read returned a managed prerequisite")
        return result

    # Managed recovery receives native availability directly after the same full audit and durable publication.
    async def read_result(
        self, *, closed: bool = False, owned: bool = False, closing_local: int | None = None
    ) -> HandoverEvidence | Pending:
        return await self._read(closed=closed, as_result=True, owned=owned, closing_local=closing_local)

    # One audit implementation owns strict verdicts, supersession, resource reconciliation and optional availability.
    async def _read(
        self,
        route: str = "trial",
        closed: bool = False,
        *,
        owned: bool = False,
        initial: bool = False,
        as_result: bool = False,
        closing_local: int | None = None,
        selected_current: int | None = None,
        stop_only: bool = False,
        allow_original_route: bool = False,
    ) -> HandoverEvidence | Pending:
        repair, gateway = None if stop_only else self.repair_audits, self.gateway

        # Stamp the original authority before the observation leaves for the station.
        def begin() -> tuple[int, str, RepairAttempt | None]:
            self.read_sequence += 1
            sequence, before = self.read_sequence, self.authority()
            attempt = (
                repair.begin(
                    before, sequence, gateway._charger_epoch, gateway.boot_observation, gateway.controls._revision
                )
                if repair is not None
                else None
            )
            return sequence, before, attempt

        sequence, before, attempt = gateway.decide(begin)

        # Interpret a complete HTTP result or failure in the decision that can publish its evidence.
        def settle(sample: HandoverEvidence | BaseException) -> HandoverEvidence | Pending:
            sample_current = False
            strict_complete = False
            owner_closure_wait = False
            resource_error: NativeContentError | None = None
            observed_route = route

            # Every terminal outcome fences older in-flight reads, even when it cannot establish freshness.
            def resolve() -> bool:
                if sequence < self.last_resolved_read:
                    return False
                self.last_resolved_read = sequence
                return True

            # Withdraw the previous freshness only if this outcome still owns the observation order.
            def invalidate() -> bool:
                if not resolve():
                    return False
                self.last_verified_at = 0
                return True

            # Accept the outcome only under the Boot and journal authority captured before the native read.
            def current() -> bool:
                return resolve() and before == self.authority()

            try:
                if isinstance(sample, BaseException):
                    raise sample
                native = sample
                if not current():
                    raise AuditSupersededError(
                        "native bounded audit was superseded by local authority",
                        reason=CurrentFailureReason.NATIVE_AUDIT_SUPERSEDED,
                    )
                sample_current = True
                observed_route = self.initial_listener_route(native) if allow_original_route else route
                measured = self._inspect(native, route=observed_route)
                if not native.is_fresh(5):
                    raise StaleEvidenceError("native observation exceeded its freshness limit")
                if (
                    selected_current is not None
                    and gateway.journal.current_change.read().settled_or_missing
                    and managed_current_ceiling(gateway.journal, self.spec) == 32
                ):
                    measured = measured.selected(selected_current)
                try:
                    inspect_history(
                        gateway.journal, self.spec.digest, list(native.history), gateway.policy.allow_local_start
                    )
                except MissingOriginalHistoryError as error:
                    # A repairable omission must not hide a simultaneous contradiction in the same native sample.
                    if resource_error := self.book.native_conflict(native.physical, owned=True):
                        raise resource_error from error
                    raise
                if initial:
                    if native.physical.history is None:
                        raise SecurityError("actual Boot introduction requires complete current history")
                    verify_initial_history(
                        gateway.journal, native.physical.history, gateway.journal.identity, self.spec.hardware_identity
                    )
                if attempt is not None and (gateway.controls._operations or gateway.charger._pending):
                    raise RecoveryRequiredError("native repair awaits settled resource operations")
                resource_error = self.book.native_conflict(
                    native.physical, owned=owned or stop_only or attempt is not None
                )
                strict_complete = True
                self.book.check_originals(native.physical)
                if not stop_only and (owned or attempt is not None):
                    self.book.owned_present(native.physical)
                if resource_error is not None:
                    raise resource_error
                # Restrictive Stop only needs the independent comparisons above and its own command record.
                if not stop_only:
                    audit_history(
                        gateway.journal, self.spec.digest, list(native.history), gateway.policy.allow_local_start
                    )
                    if observed_route == "trial" and not measured.exceeded:
                        recover_malformed_stop(self, native)
                    if self.command_source_observer is not None:
                        self.command_source_observer(native)
                    gateway.controls.decisions.schedule.record_current_source(native, gateway.boot_observation)
                    if self.ordinary_source_observer is not None:
                        self.ordinary_source_observer(native)
                if measured.exceeded:
                    raise _NativeMeasurementError(native, measured, self.authority(), sequence)
                recovery = gateway.controls.decisions.recovery
                if closing_local is not None or as_result:
                    owner_closure_wait = recovery.owner_closure_gap(self, native, closing_local)
                if closing_local is None or not owner_closure_wait:
                    _require_ready(native, False, self.allow_unplugged, closing_local)
                if not stop_only and (owned or as_result) and gateway.current_boot_seen(gateway._charger_epoch):
                    recovery.recognize_owner_closure(self, native, inventory_audited=owned or attempt is not None)
            except NativeContentError as error:
                invalidate()
                # An adapter refusal may arrive after a newer Boot; validate its authority before freezing it as strict.
                if not sample_current and not current():
                    if repair is not None:
                        repair.finish(attempt, "superseded")
                    raise AuditSupersededError("native content refusal was superseded by local authority") from error
                if repair is not None:
                    repair.finish(attempt, "strict", error)
                raise
            except _NativeMeasurementError as error:
                invalidate()
                if (
                    observed_route == "trial"
                    and error.sequence == sequence
                    and error.authority == self.authority()
                    and not isinstance(
                        readiness_decision(error.native, False, self.allow_unplugged, closing_local), Pending
                    )
                ):
                    self._remember_stop_sample(error.native, sequence)
                if repair is not None:
                    repair.finish(attempt, "measurement")
                raise
            except (NativeTransportUnavailableError, StaleEvidenceError) as error:
                invalidate()
                applicable = sample_current or current()
                if repair is not None:
                    repair.finish(attempt, "availability" if applicable else "superseded")
                if not applicable:
                    raise AuditSupersededError("native availability result was superseded") from error
                if as_result:
                    return Pending(Prerequisite.NATIVE, "recovery awaits fresh complete native evidence", error)
                if self.gateway.journal.current_change.read().recovering:
                    raise UnavailableError("current selection hold awaits fresh native evidence") from error
                ordinary = self.gateway.journal.get("managed_ordinary_recovery", {})
                intent = self.gateway.journal.get("managed_control_intent", {})
                if (
                    ordinary.get("state") == "holding"
                    and intent == {"mode": "app", "revision": ordinary.get("revision")}
                    and not (gateway.controls.ready and gateway.controls.desired() > 0)
                ):
                    raise UnavailableError("ordinary recovery awaits fresh native evidence") from error
                raise
            except (SecurityError, DeniedError, RecoveryRequiredError, UnavailableError, TimeoutError) as error:
                invalidate()
                applicable = sample_current or current()
                if repair is not None:
                    repair.finish(attempt, "readiness" if applicable else "superseded")
                if not applicable and not isinstance(error, AuditSupersededError):
                    raise AuditSupersededError("native observation was superseded by local authority") from error
                if applicable and as_result and isinstance(error, NativeReadinessError):
                    recovery, journal = gateway.controls.decisions.recovery, gateway.journal
                    local, active = error.native.physical.native_transaction_id, journal.active()
                    known = local == active or active is None and journal.latest_mapped_stop(local)
                    if (
                        owner_closure_wait
                        or error.unplugged_at_zero
                        and (known or recovery.closed_session_stop_wait(error.native))
                    ):
                        return Pending(Prerequisite.LIFECYCLE, str(error), error)
                raise
            except sqlite3.Error as error:
                invalidate()
                # Pure content comparisons precede publication; a proved resource refusal cannot become a storage wait.
                if repair is not None and resource_error is not None:
                    repair.defer(attempt, "strict", resource_error)
                    raise resource_error from error
                if repair is not None and strict_complete:
                    repair.defer(attempt, "readiness", storage_error=error)
                # A read failure that prevented comparison leaves an honest unknown fence, never an invented verdict.
                raise
            except asyncio.CancelledError:
                newest = invalidate()
                if repair is not None:
                    repair.finish(attempt, "availability" if newest else "superseded")
                raise
            if repair is not None:
                repair.finish(attempt, "validated")
            self.last_verified_at = native.physical.observed_at
            if observed_route == "trial":
                self._remember_stop_sample(native, sequence)
            if not stop_only and self.observation_listener is not None:
                self.observation_listener(native)
            # Pause still needs concrete evidence to retry a Stop for its exact open session.
            if (
                as_result
                and owner_closure_wait
                and not (
                    native.physical.transaction_open
                    and native.physical.native_transaction_id == gateway.journal.active()
                )
            ):
                return Pending(Prerequisite.LIFECYCLE, "owner session awaits a matching Stop report and native zero")
            # A valid open source remains fresh while this particular operation awaits a closed station.
            if closed:
                if as_result:
                    self._inspect(native, route=observed_route).require()
                    decision = readiness_decision(native, True, self.allow_unplugged, None)
                    if isinstance(decision, Pending):
                        return decision
                else:
                    self.require(native, route=observed_route, closed=True)
            if observed_route == "trial" and not stop_only:
                self._full_read_lifecycle = sequence, gateway.journal.lifecycle_position()
            return native

        try:
            try:
                async with asyncio.timeout(15):
                    started = time.monotonic()
                    started_boottime = host_boottime()
                    native = await self.observe()
            except TimeoutError as error:
                raise NativeTransportUnavailableError("complete native observation exceeded its deadline") from error
        except (
            NativeContentError,
            NativeTransportUnavailableError,
            StaleEvidenceError,
            SecurityError,
            DeniedError,
            RecoveryRequiredError,
            UnavailableError,
            sqlite3.Error,
            asyncio.CancelledError,
        ) as error:
            failure = error
            return gateway.decide(lambda: settle(failure))
        native = replace(native, observed_monotonic=started, observed_boottime=started_boottime)
        return gateway.decide(lambda: settle(native))

    # Compose immutable checks before a private measured verdict; it is never usable positive authority.
    def _inspect(self, native: HandoverEvidence, *, route: str = "trial") -> MeasuredValues:
        j = self.gateway.journal
        if managed_current_ceiling(j, self.spec) == 32:
            if route != "trial":
                raise NativeContentError(
                    "configuration", "managed current capability must be retired before backend restoration"
                )
            return self.spec._inspect_managed(
                native,
                j.identity,
                allow_unplugged=self.allow_unplugged,
            )
        return self.spec._inspect(native, j.identity, route, allow_unplugged=self._allow_unplugged(route))

    # Only a retired installation may verify original-route settings while the vehicle is unplugged.
    def _allow_unplugged(self, route: str) -> bool:
        return self.allow_unplugged and (route == "trial" or self.gateway.journal.phase.read().cleanup)

    # Every public native validator still enforces all bounds and its original closed-zero readiness.
    def require(self, native: HandoverEvidence, *, route: str = "trial", closed: bool = False) -> None:
        self._inspect(native, route=route).require()
        _require_ready(native, closed, self._allow_unplugged(route), None)

    # A private verdict retains selected-meter facts while the controller completes nonmeasurement checks.
    def _selected_measurements(self, native: HandoverEvidence, measured: MeasuredValues) -> MeasuredValues:
        j = self.gateway.journal
        if managed_current_ceiling(j, self.spec) == 32:
            selected = j.get("control", {}).get("resume_limit", MANAGED_DEFAULT_CURRENT_A)
            if type(selected) not in (int, float) or not 6 <= selected <= 32:
                raise SecurityError("managed selected current is malformed")
            return measured.selected(selected)
        return measured

    # The independent connector limit must agree after the station profile's presence has been verified.
    def require_selected_output(self, native: HandoverEvidence, *, retained_ceiling: float | None = None) -> None:
        gateway = self.gateway
        ceiling = gateway.controls.desired() if retained_ceiling is None else retained_ceiling
        if (
            native.physical.transaction_open
            and native.output_limit_a > ceiling
            and gateway.journal.current_change.read().settled_or_missing
        ):
            self.last_verified_at = 0
            raise NativeContentError("content", "actual native output limit exceeds the selected current")

    # Selected-limit enforcement gates every existing positive caller without any opt-out flag.
    def require_selected(self, native: HandoverEvidence) -> None:
        measured = self._selected_measurements(native, self._inspect(native))
        if measured.exceeded:
            raise SecurityError("actual native power exceeds the selected managed current")

    # Renew a retained ceiling after Boot without rewriting it or creating a missing station profile.
    async def require_retained_station(self, limit: float) -> None:
        j = self.gateway.journal
        closing_local = None
        if limit == 0:
            active = j.active()
            closing_local = active if j.is_owner_session(active) else j.latest_owner_stop_id()
        try:
            native = await self.read(owned=True, closing_local=closing_local)
        except _NativeMeasurementError as error:
            raise UnavailableError("retained station awaits a settled measurement") from error
        owner_closure = closing_local is not None and self.gateway.controls.decisions.recovery.owner_closure_gap(
            self, native, closing_local
        )
        if not owner_closure:
            self.require_known_session(native)
        if self._selected_measurements(native, self._inspect(native)).exceeded:
            raise UnavailableError("retained station awaits a settled measurement")
        if not any(
            resource.identifier == HUB_PROFILE_ID and resource.canonical.get("limit") == limit
            for resource in native.physical.resources
        ):
            raise SecurityError("charger did not retain the commissioned station ceiling across Boot")
        if not owner_closure:
            self.require_selected_output(native)

    # Only a copy of the already validated USER scalar is normalized; original admission bytes are never rewritten.
    def binding_digest(self, native: HandoverEvidence) -> str:
        if managed_current_ceiling(self.gateway.journal, self.spec) == 32:
            return fingerprint(native.configuration | {"AmpLmt": "6"})
        return native.physical.configuration_digest

    # Restrictive recovery still belongs to the already commissioned installation and its exact configuration.
    def commissioned_binding_matches(self, native: HandoverEvidence) -> bool:
        journal, spec = self.gateway.journal, self.spec
        handover = journal.get("native_bounded_handover", {})
        return (
            journal.phase.read().supervised
            and not journal.phase.starting
            and journal.get("managed_mode")
            == {"mode": "app_schedule", "spec_digest": spec.digest, "local_start": False}
            and handover.get("stage") == "admitted"
            and handover.get("spec") == spec.value()
            and not handover.get("fault")
            and fingerprint(journal.get("boot")) == spec.boot_digest
            and journal.get("trial_binding")
            == {
                "configuration_digest": self.binding_digest(native),
                "station": self.choice.value(),
                "boot_digest": spec.boot_digest,
            }
        )

    # Initial connected admission has its own guard; allocation is reserved before adding any mode metadata.
    async def admit(self) -> None:
        journal = self.gateway.journal
        if journal.phase.read().value != "prepared":
            raise RecoveryRequiredError("native bounded admission requires a fresh prepared journal")
        native = await self.observe()
        self.gateway.decide(lambda: self._accept_admission(native), priority=CommandPriority.RESTRICT)

    # Admit the observed station against the prepared journal in one decision.
    def _accept_admission(self, native: HandoverEvidence) -> None:
        journal = self.gateway.journal
        if journal.phase.read().value != "prepared":
            raise RecoveryRequiredError("native bounded admission requires a fresh prepared journal")
        self.spec.require_admission(native, journal.identity, route="original")
        self.book.require_profile_free_baseline()
        if native.physical.history is None:
            raise SecurityError("native bounded admission requires complete actual history")
        initialize_allocation(journal, native.physical.history, journal.identity, self.spec.hardware_identity)
        with journal.atomic():
            self.book.activate_bounded(native, self.spec.hardware_identity)
            self.save("admitted", original_history=list(native.history))
            journal.control.admit()
            journal.phase.begin_introduction()

    # Live introduction bodies retain their pending restrictive effects through all awaited cleanup.
    @property
    def introduction_pending(self) -> bool:
        return bool(self._introductions) or (
            self.introduction_service_pending is not None and self.introduction_service_pending()
        )

    # Every invocation owns its own token, so finishing one cannot hide another live introducer.
    @contextmanager
    def _introduction_work(self) -> Iterator[None]:
        token = object()
        self._introductions.add(token)
        try:
            yield
        finally:
            self._introductions.discard(token)

    # Bind only an actual fresh Boot after routing under six amps; reconnects return to a zero hold.
    async def introduce(self, *, selected_current: int | None = None) -> HandoverEvidence:
        with self._introduction_work():
            gateway, journal = self.gateway, self.gateway.journal
            decisions = gateway.controls.decisions.recovery
            try:
                claim = decisions.begin_introduction(self)
                native = await self.read(
                    closed=claim.first_zero,
                    owned=True,
                    initial=claim.binding is None,
                    selected_current=selected_current,
                    closing_local=None if claim.first_zero else self.recovery_closing_local(),
                )
            except (
                NativeReadinessError,
                NativeTransportUnavailableError,
                StaleEvidenceError,
                UnavailableError,
                TimeoutError,
                sqlite3.Error,
            ) as error:
                # Retrying the claim or observation cannot replay a Stop, ceiling change or lifecycle event.
                raise IntroductionDeferredError("introduction awaits its claim and fresh native evidence") from error
            read_sequence = self.last_resolved_read

            try:
                recovering = gateway.decide(
                    lambda: decisions.prepare_introduction(
                        self, claim, native, read_sequence, selected_current=selected_current
                    ),
                    priority=CommandPriority.RESTRICT,
                )
                if recovering and claim.first_zero:
                    # Stay in initial admission until its first zero succeeds,
                    # including a genuinely unapplied refusal.
                    ticket = journal.get("control", {}).get("ticket")
                    intent = journal.get("managed_control_intent", {})

                    # Initial admission must prove zero against this exact Boot before it can finish.
                    def same_boot() -> None:
                        if current_scope(gateway) != claim.scope:
                            raise UnavailableError("initial zero belongs to a superseded Boot")

                    try:
                        await gateway.controls.ensure_ceiling(guard=same_boot)
                        same_boot()
                    except (UnavailableError, TimeoutError) as error:
                        # Only this zero may have been sent; reread the binding and owned receipt before retrying.
                        raise IntroductionDeferredError("initial introduction awaits its restrictive zero") from error
                    except DeniedError as error:
                        if not decisions.initial_zero_superseded(gateway, intent, ticket):
                            raise
                        raise IntroductionDeferredError("initial zero was superseded by a newer owner Pause") from error

                verified_revision = gateway.decide(
                    lambda: decisions.confirm_introduction(self, claim, recovering), priority=CommandPriority.RESTRICT
                )
            except sqlite3.Error as error:
                # This prefix owns only metadata and restrictive zero; later Stop-capable work is not replayed.
                raise IntroductionDeferredError("introduction awaits required journal storage") from error
            protection = decisions.reconnect_protection(self, claim, native)
            if protection == "zero":
                try:
                    await gateway.controls.ensure_ceiling()
                except UnavailableError, TimeoutError, StationZeroStorageError:
                    # Runtime can retry the exact-Boot zero proof without rerunning this audit or Stop.
                    pass
            elif protection == "missing_station":
                assert self.stop_missing_station is not None
                await self.stop_missing_station()
            elif protection == "stop":
                # Introduction has its own authority checks, but a saved Stop has the same meaning here.
                def station_flowing() -> bool:
                    return self.still_drawing(native, read_sequence)

                if gateway.controls.stop_work_needed(journal.active(), station_flowing=station_flowing):
                    try:
                        await self.stop_after_introduction(station_flowing)
                    except UnavailableError, TimeoutError, StationZeroStorageError:
                        # Exact Stop evidence stays with its owner while runtime retries the separate zero proof.
                        pass

            gateway.decide(
                lambda: decisions.publish_introduction(self, claim.epoch, verified_revision),
                priority=CommandPriority.RESTRICT,
            )
            return native

    # Use the shared owner's exact closed-zero proof to finish the paused introduction.
    def confirm_paused_introduction(self, native: HandoverEvidence) -> None:
        self.gateway.controls.decisions.recovery.confirm_paused_introduction(self, native)

    # An unknown native transaction is external activity, never a proxy-created Start or inferred Stop.
    def require_known_session(self, native: HandoverEvidence) -> None:
        decision = self.session_decision(native)
        if isinstance(decision, Pending):
            raise NativeSessionPendingError(decision.detail)

    # Independently verify native zero against real journal closure and the current owned station profile.
    def stop_zero_refusal(self, native: HandoverEvidence, *, local: int | None = None) -> str | None:
        g, j = self.gateway, self.gateway.journal
        self.require(native, closed=True)
        if not observe_closure(j.active(), native).confirms_idle:
            raise NativeSessionPendingError("native and local transaction closure disagree")
        if not j.outcomes.stop_report_closed(local):
            raise NativeSessionPendingError("the exact Stop still awaits its charger report")
        present = self.book.owned_present(native.physical, record_unchanged=False)
        if not g.current_boot_seen(g._charger_epoch):
            return "boot_unconfirmed"
        return self.station_zero_refusal(present)

    # Pause, shutdown and positive release all use the same independently verified zero profile.
    def station_zero_refusal(self, present: list[Resource]) -> str | None:
        g, j = self.gateway, self.gateway.journal
        if not g.controls.ready:
            return "station ceiling is unconfirmed"
        if g.controls.desired() != 0:
            return "station ceiling is not zero"
        station = [resource for resource in present if resource.identifier == HUB_PROFILE_ID]
        row = j.db.execute(
            "SELECT state,confirmed FROM trial_resources WHERE key=?", (f"profile:{HUB_PROFILE_ID}",)
        ).fetchone()
        if not self.book.confirmed_station_zero(station, row):
            return "owned station zero receipt is missing"
        return None

    # Keep the latest structurally valid reading available only for restrictive decisions on this connection.
    def _remember_stop_sample(self, native: HandoverEvidence, sequence: int) -> None:
        scope = current_control_scope(self.gateway)
        if scope is not None:
            self._stop_sample = sequence, scope, native

    # Reuse only the latest resolved sample of this session on the current commissioned charger connection.
    def _current_stop_sample(self, local: int | None, *, include_closed: bool = False) -> HandoverEvidence | None:
        latest = self._stop_sample
        markers = (local, None) if include_closed else (local,)
        if (
            latest is None
            or latest[0] != self.last_resolved_read
            or not control_scope_matches(self.gateway, latest[1])
            or latest[2].physical.native_transaction_id not in markers
            or not self.commissioned_binding_matches(latest[2])
        ):
            return None
        return latest[2]

    # A newer full audit can replace the periodic idle sample only with current closure and owned profile evidence.
    def current_idle_admission_sample(self) -> HandoverEvidence | None:
        g, j = self.gateway, self.gateway.journal
        if self._full_read_lifecycle != (self.last_resolved_read, j.lifecycle_position()) or j.active() is not None:
            return None
        native = self._current_stop_sample(None)
        if (
            native is None
            or native.physical.transaction_open
            or not native.is_fresh(15)
            or native.physical.observed_at != self.last_verified_at
            or self.book.native_conflict(native.physical, owned=True) is not None
            or not any(
                resource.identifier == HUB_PROFILE_ID and resource.canonical.get("limit") == g.controls.desired()
                for resource in native.physical.resources
            )
        ):
            return None
        return native

    # Either report can close first. Diagnostics require a fresh audit of the exact session or its closed marker.
    def owner_closure_observed(self, local: int, now: float) -> bool:
        sample = self._current_stop_sample(local, include_closed=True)
        verified_at = self.last_verified_at
        return (
            sample is not None
            and sample.physical.observed_at == verified_at
            and 0 < verified_at <= now <= verified_at + 5
            and sample.is_fresh(5)
            and not any(sample.currents_a + sample.powers_w)
        )

    # An ordinary Stop needs current verified open evidence. A protective Stop can use separate proof.
    def session_stop_verified(self, local: int) -> bool:
        sample = self._current_stop_sample(local)
        return (
            sample is not None
            and sample.physical.transaction_open
            and sample.physical.observed_at == self.last_verified_at
            and sample.is_fresh(15)
        )

    # Refresh independent evidence before reusing an earlier Stop. A missing proof permits a guarded physical Stop.
    async def refresh_stop_zero(self, local: int) -> None:
        try:
            async with asyncio.timeout(2):
                await self.read(closing_local=local, stop_only=True)
        except DeniedError, SecurityError, RecoveryRequiredError, UnavailableError, TimeoutError:
            return
        except sqlite3.Error:
            if self.gateway.journal.db.in_transaction:
                raise

    # A current no-draw sample can settle an explicit Stop's choice without establishing a maintained hold.
    def _stop_no_draw_sample(self, local: int) -> HandoverEvidence | None:
        sample = self._current_stop_sample(local)
        j = self.gateway.journal
        if (
            sample is None
            or sample.physical.observed_at != self.last_verified_at
            or not sample.physical.transaction_open
            or j.active() != local
            or not sample.is_fresh(5)
        ):
            return None
        try:
            sample.physical.require_fresh(j.identity, 5)
        except StaleEvidenceError:
            return None
        return None if any((*sample.currents_a, *sample.powers_w, sample.physical.power_w)) else sample

    # Accept only an exact, sufficiently recent native observation of stopped draw.
    def stop_no_draw_verified(self, local: int) -> bool:
        return self._stop_no_draw_sample(local) is not None

    # Compare renewed draw only if the observation began after the earlier acceptance.
    def stop_draw_observed_at(self, local: int) -> float | None:
        sample = self._current_stop_sample(local)
        if sample is not None and self.still_drawing(sample, self.last_resolved_read):
            return sample.observed_monotonic
        return None

    # A protective hold additionally needs independent proof that its native offer is still zero.
    def stop_zero_verified(self, local: int) -> bool:
        sample = self._stop_no_draw_sample(local)
        return (
            sample is not None
            and sample.output_limit_a == 0
            and self.station_zero_refusal(list(sample.physical.resources)) is None
        )

    # A newer valid reading for the exact session can confirm or contradict an earlier draw observation.
    def still_drawing(self, native: HandoverEvidence, sequence: int) -> bool:
        j = self.gateway.journal
        if sequence != self.last_resolved_read:
            latest = self._current_stop_sample(native.physical.native_transaction_id)
            if latest is None:
                return False
            native = latest
        if (
            not native.physical.transaction_open
            or native.physical.native_transaction_id != j.active()
            or not native.is_fresh(5)
        ):
            return False
        try:
            native.physical.require_fresh(j.identity, 5)
        except StaleEvidenceError:
            return False
        return any(value != 0 for value in (*native.currents_a, *native.powers_w, native.physical.power_w))

    # A managed reconnect can explain an unplugged native marker using the exact latest recorded Stop.
    def recovery_closing_local(self) -> int | None:
        journal = self.gateway.journal
        active = journal.active()
        if active is None and journal.get("managed_mode"):
            return (
                journal.latest_mapped_stop_id()
                or journal.latest_owner_stop_id()
                or journal.outcomes.latest_closed_session_stop_id()
            )
        return active

    # A physical/ledger closure gap is ordinary pending evidence and never authority to adopt or stop a session.
    def session_decision(self, native: HandoverEvidence) -> GateDecision:
        known = self.gateway.journal.active()
        if native.physical.transaction_open:
            if known is None or native.physical.native_transaction_id != known:
                return Pending(
                    Prerequisite.LIFECYCLE, "bounded external native activity awaits lifecycle reconciliation"
                )
        elif native.physical.native_transaction_id is not None or known is not None:
            return Pending(Prerequisite.LIFECYCLE, "native and local transaction closure disagree")
        return ALLOW

    # Ask the shared owner which existing session a restrictive introduction can observe.
    def require_recovery_session(self, native: HandoverEvidence) -> None:
        self.gateway.controls.decisions.recovery.require_recovery_session(self, native)

    # Default recovery requires an empty queue; managed local recovery retains queued observations and the zero hold.
    async def resume(
        self,
        *,
        local_only: bool = False,
        continuing_local: int | None = None,
        preserve_expired_start: Callable[[HandoverEvidence, int | None], bool] | None = None,
    ) -> dict[str, Any]:
        result = await self.resume_result(
            local_only=local_only, continuing_local=continuing_local, preserve_expired_start=preserve_expired_start
        )
        if isinstance(result, Pending):
            require_allowed(result)
            raise AssertionError("pending resume did not stop the legacy caller")
        return result

    # Zero acknowledgement shares one transaction and returns ordinary prerequisites without location-dependent catches.
    async def resume_result(
        self,
        *,
        local_only: bool = False,
        continuing_local: int | None = None,
        preserve_expired_start: Callable[[HandoverEvidence, int | None], bool] | None = None,
    ) -> dict[str, Any] | Pending:
        if type(local_only) is not bool:
            raise SecurityError("local recovery permission must be explicit")
        async with self.lock:
            gateway = self.gateway
            decisions = gateway.controls.decisions.recovery
            claim = decisions.prepare_resume(self, local_only)
            native = await self.read_result(closed=continuing_local is None)
            if isinstance(native, Pending):
                return native
            sequence = self.last_resolved_read

            return gateway.decide(
                lambda: decisions.acknowledge_resume(
                    self, claim, native, sequence, local_only, continuing_local, preserve_expired_start
                )
            )

    # Read the station profile independently of an incoming report's still-unassigned transaction number.
    async def commit_reported_start(self, commit: Callable[[], dict[str, Any]]) -> dict[str, Any]:
        g, j = self.gateway, self.gateway.journal

        # An inventory readback can add a digest without changing the authority or the confirmed profile.
        def report_scope() -> dict[str, Any]:
            return {
                **self._authority_state(include_observed_digests=False),
                "intent": j.get("managed_control_intent"),
                "pause": j.get(OWNER_PAUSE),
            }

        original = g.decide(report_scope)
        expected = fingerprint(original)
        intent, control = original["intent"], original["control"]
        confirmed = None
        if (
            isinstance(intent, dict)
            and intent.get("mode") == "paused"
            and isinstance(control, dict)
            and control.get("owner") == "local"
            and control.get("inhibit") is True
            and control.get("uncertain") is True
            and decode_pause_claim(original["pause"]).owns(decode_intent(intent), control.get("ticket"))
            and g.controls.ready
            and g.controls.desired() == 0
        ):
            confirmed = fingerprint({**original, "control": {**control, "uncertain": False}})

        # Recheck both before starting a read and before using its result.
        def require_original_scope() -> None:
            nonlocal expected, confirmed
            current = fingerprint(report_scope())
            if current == expected:
                return
            if current != confirmed or not g.controls.ready or g.controls.desired() != 0:
                raise AuditSupersededError("reported Start crossed a change to its charging owner")
            # Confirmation of this same Pause can advance the fence once. Reopening uncertainty cannot.
            expected, confirmed = current, None

        # Share the observation order with full native reads so a superseded result cannot revoke a newer proof.
        def begin() -> int:
            require_original_scope()
            self.read_sequence += 1
            return self.read_sequence

        # This profile alone cannot make a full native sample fresh. A current contradiction withdraws that proof.
        def check(sequence: int, profiles: tuple[Resource, ...]) -> dict[str, Any] | None:
            require_original_scope()
            if sequence < self.last_resolved_read:
                if self.last_verified_at > 0:
                    return None
                raise AuditSupersededError("a newer native read invalidated the reported Start proof")
            try:
                self.book.require_confirmed_station(profiles, g.controls.desired())
            except DeniedError:
                self.last_resolved_read = sequence
                self.last_verified_at = 0
                raise
            return commit()

        try:
            async with asyncio.timeout(5):
                # A newer poll may record inventory proof. Reread under the same owner within the deadline.
                while True:
                    sequence = g.decide(begin)
                    profiles = await self.observe_profiles()
                    result = await g.decide_report(lambda: check(sequence, profiles))
                    if result is not None:
                        return result
                    await asyncio.sleep(0)
        except TimeoutError as error:
            raise UnavailableError("the native station profile read timed out") from error

    # This check runs inside the actual outgoing RPC gate, after waits and immediately before the send guard.
    async def validate_send(self, action: str, payload: dict[str, Any]) -> Guard | Pending | None:
        if action == "DataTransfer" and is_safe_transaction_query(payload):
            return None
        if action in ("GetConfiguration", "GetCompositeSchedule", "TriggerMessage", "RemoteStopTransaction"):
            return None
        zero = action == "SetChargingProfile" and profile_projection(payload)["limit"] == 0
        if zero:
            return None  # Existing ledger guards still forbid recreating a station profile after verified absence.
        closed = self.gateway.controls.decisions.profile_requires_closed(action)
        # Managed release uses the common typed prerequisite path, irrespective of its source or call location.
        if self.book.before_positive_release is not None:
            observed = await self.read_result(closed=closed)
            if isinstance(observed, Pending):
                return observed
            native = observed
        else:
            native = await self.read(closed=closed)
        authority, sequence = self.authority(), self.last_resolved_read
        validated = self.gateway.decide(
            lambda: self._accept_send_observation(action, payload, native, authority, sequence)
        )
        if isinstance(validated, Pending):
            return validated

        # The transport can yield after validation. Recheck authority and elapsed lifetime before it records the send.
        def require_current() -> Pending | None:
            if self.last_verified_at == 0 or sequence != self.last_resolved_read or validated != self.authority():
                raise AuditSupersededError("outgoing validation was superseded before dispatch")
            native.physical.require_fresh(self.gateway.journal.identity, 5)
            if not native.is_fresh(5):
                return Pending(Prerequisite.SUPERSEDED, "outgoing validation expired before dispatch")
            return None

        return require_current

    # Apply the independent send evidence before the final wire guard and resource receipt.
    def _accept_send_observation(
        self, action: str, payload: dict[str, Any], native: HandoverEvidence, authority: str, sequence: int
    ) -> str | Pending:
        if authority != self.authority() or sequence != self.last_resolved_read:
            raise AuditSupersededError("outgoing validation crossed a newer native observation or authority")
        journal, control = self.gateway.journal, self.gateway.controls
        start = local_start_receipt(journal)
        claim = journal.control.read().values
        ticket = claim.get("ticket")
        held_start = (
            isinstance(ticket, str)
            and start.get("ticket") == ticket
            and start.get("held_at_zero") is True
            and claim.get("inhibit") is True
        )
        arming_cutoff = held_start and action == "DataTransfer" and control.is_arming_scheduled_stop(payload)
        if action in (
            "RemoteStartTransaction",
            "SetChargingProfile",
            "DataTransfer",
        ) and self.book.record_missing_station(native.physical):
            raise DeniedError("the managed station ceiling is missing from the fresh native inventory")
        if action == "RemoteStartTransaction" and journal.get("managed_mode"):
            self.book.require_confirmed_station(native.physical.resources, control.desired())
            if held_start:
                decision = self._confirm_send_zero(native, None)
                if isinstance(decision, Pending):
                    return decision
        if arming_cutoff:
            local = start.get("local")
            if type(local) is not int:
                return Pending(Prerequisite.LIFECYCLE, "cutoff arming awaits its exact held session")
            decision = self._confirm_send_zero(native, local)
            if isinstance(decision, Pending):
                return decision
        if action == "SetChargingProfile" and profile_projection(payload)["id"] == HUB_PROFILE_ID:
            release = control.release_attempt
            preparing_start = (
                journal.get("managed_mode") and start.get("stage") == "prepared" and start.get("ticket") == ticket
            )
            if held_start:
                assert isinstance(ticket, str)
                local = start.get("local")
                if type(local) is not int or not control.scheduled_stop_armed(ticket):
                    return Pending(Prerequisite.SOURCE, "the held Start awaits its accepted charger cutoff")
                decision = self._confirm_send_zero(native, local)
                if isinstance(decision, Pending):
                    return decision
            elif release is not None or preparing_start:
                decision = self._confirm_send_zero(native, release.continuing_local if release is not None else None)
                if isinstance(decision, Pending):
                    return decision
        self.require_selected(native)
        self.require_selected_output(native)
        decision = self.gateway.controls.decisions.current_profile_decision(self.gateway, action, native)
        if isinstance(decision, Pending):
            return decision
        if self.positive_guard is not None and not arming_cutoff:
            decision = self.positive_guard(native)
            if isinstance(decision, Pending):
                return decision
        if action == "ClearChargingProfile":
            require_lifecycle_idle(self.gateway)
            present = self.book.owned_present(native.physical)
            identifier = payload.get("id")
            if set(payload) != {"id"}:
                raise SecurityError("native bounded clear requires an exact owned profile")
            phase = self.gateway.journal.phase.read()
            if phase.active:
                if identifier == HUB_PROFILE_ID or not any(
                    resource.kind == "profile" and resource.identifier == identifier for resource in present
                ):
                    raise SecurityError("native bounded clear requires an exact cloud-owned profile")
            else:
                if phase.value == "rollback":
                    self.book.require_zero_station(present)
                if not present or present[0].identifier != identifier:
                    raise SecurityError("native bounded cleanup requires the exact next owned resource")
        else:
            self.require_known_session(native)
            if (
                not self.gateway.journal.phase.read().active
                or self.gateway.journal.phase.starting
                or self.gateway.journal.get("native_bounded_handover", {}).get("stage") != "admitted"
            ):
                raise RecoveryRequiredError("native bounded positive controls remain frozen")
        # The successful audit may update its own observation record. Fence the resulting authority here.
        return self.authority()

    # Confirm the same held session and station zero on the observation used for this positive send.
    def _confirm_send_zero(self, native: HandoverEvidence, continuing_local: int | None) -> GateDecision:
        physical = native.physical
        if (
            self.gateway.journal.active() != continuing_local
            or physical.native_transaction_id != continuing_local
            or physical.transaction_open != (continuing_local is not None)
        ):
            return Pending(Prerequisite.LIFECYCLE, "the held session changed before the positive write")
        decision = readiness_decision(native, continuing_local is None, self.allow_unplugged)
        if isinstance(decision, Pending):
            return decision
        if native.output_limit_a != 0 or any(value != 0 for value in native.currents_a + native.powers_w):
            return Pending(Prerequisite.ZERO_PROOF, "the positive write awaits actual zero output")
        self.book.owned_present(physical, record_unchanged=False)
        self.book.require_confirmed_station(physical.resources, 0)
        return ALLOW

    # During cleanup, wait only for the two independent reports of the session this cleanup started with.
    def _cleanup_closure_pending(self, native: HandoverEvidence, closing_local: int | None) -> bool:
        journal = self.gateway.journal
        if closing_local is None:
            return False
        active = journal.active()
        if not native.physical.transaction_open:
            return active == closing_local and native.physical.native_transaction_id is None
        return (
            active is None
            and native.physical.native_transaction_id == closing_local
            and journal.db.execute(
                "SELECT 1 FROM transactions WHERE local=? AND stop IS NOT NULL", (closing_local,)
            ).fetchone()
            is not None
        )

    # Stop actual known work, drain real lifecycle delivery, then clear exact owned profiles with station last.
    async def cleanup(
        self, quiesce: Callable[[], Awaitable[None]], *, connection: tuple[int, str] | None = None
    ) -> dict[str, Any]:
        if managed_current_ceiling(self.gateway.journal, self.spec) != 6:
            raise SecurityError("retire the managed current capability before legacy cleanup")
        async with self.lock:
            gateway, journal = self.gateway, self.gateway.journal
            if journal.phase.read().value == "backend_restore_pending":
                native = await self.read(closed=True)
                if self.book.owned_present(native.physical):
                    raise RecoveryRequiredError("native bounded cleanup awaits independently verified profile absence")
                return {"profiles_restored": True, "native_limit_a": 6, "complete": False}
            if journal.phase.read().value not in ("active", "recovering", "blocked", "rollback"):
                raise RecoveryRequiredError("native bounded cleanup is not available in this phase")
            if journal.phase.read().value != "rollback":
                self.save("closing")
                journal.phase.block()
                initial = await self.read()
                present = self.book.owned_present(initial.physical)
                self.require_known_session(initial)
                closing_local = journal.active()
                if present or initial.physical.transaction_open or journal.get("control", {}).get("start_pending"):
                    await gateway.stop()
                async with asyncio.timeout(30):
                    while True:
                        try:
                            native = await self.read()
                        except (AuditSupersededError, NativeSessionClosedDuringAuditError) as error:
                            if isinstance(error, NativeSessionClosedDuringAuditError) and error.local != closing_local:
                                raise
                            # Obtain a new complete observation when the known Stop crossed the read.
                            await asyncio.sleep(0.1)
                            continue
                        if isinstance(self.session_decision(native), Pending):
                            if not self._cleanup_closure_pending(native, closing_local):
                                self.require_known_session(native)
                            await asyncio.sleep(0.1)
                            continue
                        if not native.physical.transaction_open:
                            try:
                                require_lifecycle_idle(gateway)
                                break
                            except RecoveryRequiredError:
                                pass
                        await asyncio.sleep(0.1)
            native = await self.read(closed=True)

            # Move to cleanup only after the actual closed read and its inventory agree.
            def begin_cleanup() -> None:
                require_lifecycle_idle(gateway)
                self.book.owned_present(native.physical)
                journal.phase.begin_cleanup()
                self.save("clearing")
                gateway.controls.invalidate()

            gateway.decide(begin_cleanup, priority=CommandPriority.RESTRICT)
            await quiesce()
            epoch = gateway._charger_epoch

            # Managed retirement clears profiles only on the exact connection and Boot it commissioned for cleanup.
            def require_connection() -> None:
                gateway._require_epoch("charger", epoch)
                if connection is not None:
                    if connection != (epoch, gateway.boot_observation) or not gateway.current_boot_seen(epoch):
                        raise RecoveryRequiredError("cleanup connection or Boot changed")
                    self.spec.require_boot(journal.get("boot"))

            async with gateway.charger.sequence(0, require_connection) as call:
                while True:
                    native = await self.read(closed=True)

                    # Record which verified resource the next clear is allowed to address.
                    def prepare_clear() -> Resource | None:
                        require_lifecycle_idle(gateway)
                        present = self.book.owned_present(native.physical)
                        if not present:
                            return None
                        resource = present[0]
                        if resource.kind != "profile":
                            raise SecurityError("native bounded cleanup cannot automatically delete native plans")
                        self.save("clearing", clear_intent={"key": resource.key, "digest": resource.digest})
                        return resource

                    resource = gateway.decide(prepare_clear, priority=CommandPriority.RESTRICT)
                    if resource is None:
                        break
                    try:
                        answer = await call(
                            "ClearChargingProfile", commands.clear_charging_profile(resource.identifier)
                        )
                        if answer[0] != 3 or answer[2].get("status") not in ("Accepted", "Unknown"):
                            raise UnavailableError("native bounded cleanup was not acknowledged")
                    except UnavailableError:
                        # Only independently verified absence resolves a lost reply; never infer a command retry.
                        pass
                    verification = await self.read(closed=True)
                    gateway.decide(
                        lambda: self._require_clear_observation(verification, resource),
                        priority=CommandPriority.RESTRICT,
                    )
            gateway.decide(self._complete_cleanup, priority=CommandPriority.RESTRICT)
            return {"profiles_restored": True, "native_limit_a": 6, "complete": False}

    # A reply alone cannot settle a clear. Check the exact resource in the independent inventory.
    def _require_clear_observation(self, native: HandoverEvidence, resource: Resource) -> None:
        if any(row.key == resource.key for row in self.book.owned_present(native.physical)):
            raise UnavailableError("native bounded cleanup has not established physical profile absence")

    # Persist cleanup only after every intended resource is independently absent.
    def _complete_cleanup(self) -> None:
        journal = self.gateway.journal
        with journal.atomic():
            self.save("awaiting_backend", clear_intent={})
            journal.phase.await_backend()

    # A route intent is durable and narrowly scoped; a native adapter performs only this exact four-field patch.
    async def restore_route(self, patch: NativePatch, retire: Callable[[], Awaitable[None]]) -> None:
        journal = self.gateway.journal
        if journal.phase.read().value != "backend_restore_pending":
            raise RecoveryRequiredError("native bounded resources are not yet restored")
        state = journal.get("native_bounded_handover", {})
        current = await self.observe()
        if state.get("stage") == "route_intent" and current.configuration == self.spec.configuration("original"):
            self._require_route_cleanup(await self.read(route="original", closed=True))
            self.gateway.decide(self._confirm_restored_route)
            return
        self._require_route_cleanup(await self.read(closed=True))
        self.save("route_intent")
        await retire()
        disconnected = await self.read(closed=True)
        self._require_route_cleanup(disconnected)
        if self.gateway.charger.sender is not None or disconnected.physical.upstream_connected:
            raise UnavailableError("retired proxy's native connection must be observed offline before routing")
        self.save("route_intent", backend_outage_at=disconnected.physical.observed_at)
        await patch({key: self.spec.original_configuration[key] for key in self.spec.trial_route}, disconnected)
        self._require_route_cleanup(await self.read(route="original", closed=True))
        self.gateway.decide(self._confirm_restored_route)

    # Recheck that teardown or a lost reply did not leave any proxy-owned resource installed.
    def _require_route_cleanup(self, native: HandoverEvidence) -> None:
        gateway, journal = self.gateway, self.gateway.journal
        require_lifecycle_idle(gateway)
        state = journal.get("native_bounded_handover", {})
        fault = journal.get("trial_inventory_fault", {})
        # After verified cleanup, a route retry can independently verify that a reappeared profile is gone.
        if (
            isinstance(fault, dict)
            and fault.get("reason") == "resource_reappeared"
            and isinstance(resource := fault.get("resource"), str)
            and resource.startswith("profile:")
            and journal.phase.read().value == "backend_restore_pending"
            and state.get("stage") in ("awaiting_backend", "route_intent")
            and not state.get("route_restored")
            and journal.get(MANAGED_RESTORE_INTENT) == self.spec.digest
            and self.allow_unplugged
            and gateway.charger.sender is None
        ):
            if not native.is_fresh(5):
                raise StaleEvidenceError("restoration requires fresh native evidence")
            self.book.require_restored_inventory(native.physical, resource)
            return
        if self.book.owned_present(native.physical):
            raise SecurityError("native bounded resources remain installed")

    # The original route is confirmed only by an actual post-change read.
    def _confirm_restored_route(self) -> None:
        if self.gateway.charger.sender is not None:
            raise RecoveryRequiredError("proxy transport remains attached during original route verification")
        self.save("awaiting_backend", route_restored=True)

    # Reconnection requires an actual fresh offline view followed by online, after the original route was restored.
    async def observe_backend(self) -> dict[str, Any]:
        journal = self.gateway.journal
        state = journal.get("native_bounded_handover", {})
        if journal.phase.read().value != "backend_restore_pending" or not state.get("route_restored"):
            raise RecoveryRequiredError("native bounded original route has not been independently verified")
        if self.gateway.charger.sender is not None:
            raise SecurityError("proxy transport remains attached during original-backend verification")
        native = await self.read(route="original")
        return self.gateway.decide(lambda: self._accept_backend_observation(state, native))

    # Store the original backend's actual observed transition against its saved route.
    def _accept_backend_observation(self, state: dict[str, Any], native: HandoverEvidence) -> dict[str, Any]:
        journal = self.gateway.journal
        if journal.get("native_bounded_handover", {}) != state or self.gateway.charger.sender is not None:
            raise RecoveryRequiredError("backend observation was superseded during verification")
        if not native.physical.upstream_connected:
            self.save("awaiting_backend", backend_outage_at=native.physical.observed_at)
            return {"original_backend_connected": False, "native_limit_a": 6, "complete": False}
        # The fresh original-route read started after this exact journal state was loaded.
        # Wall-clock corrections between the two observations cannot reverse that order.
        outage_at = state.get("backend_outage_at")
        if isinstance(outage_at, bool) or not isinstance(outage_at, (int, float)) or not 0 < outage_at < float("inf"):
            raise UnavailableError("original backend needs a fresh observed offline-to-online transition")
        self.save("backend_verified", backend_verified_at=native.physical.observed_at)
        return {"original_backend_connected": True, "native_limit_a": 6, "complete": False}

    # Restore the normal current limit only after independent native closure and original-backend verification.
    async def restore_settings(self, patch: NativePatch) -> dict[str, Any]:
        journal = self.gateway.journal
        state = journal.get("native_bounded_handover", {})
        if state.get("stage") not in ("backend_verified", "settings_intent"):
            raise RecoveryRequiredError("native bounded original backend has not been verified")
        if self.gateway.charger.sender is not None:
            raise SecurityError("proxy is still attached during current-limit restoration")
        native = await self.observe()
        # A lost write reply is reconciled from actual full native state before any possible resend.
        if native.configuration == self.spec.original_configuration and state.get("stage") != "settings_intent":
            raise RecoveryRequiredError("normal current settings changed without the recorded restoration intent")
        if native.configuration != self.spec.original_configuration:
            idle = await self.read(route="original", closed=True)
            self.require_restore_idle(idle)
            self.save("settings_intent")
            idle = await self.read(route="original", closed=True)
            self.require_restore_idle(idle)
            await patch({"AmpLmt": self.spec.original_configuration["AmpLmt"]}, idle)
            native = await self.observe()
        self.gateway.decide(lambda: self._complete_settings_restoration(native), priority=CommandPriority.RESTRICT)
        return {"original_configuration_restored": True, "native_backend_connected": True, "complete": True}

    # Complete restoration only from verified settings, history and original-backend connection.
    def _complete_settings_restoration(self, native: HandoverEvidence) -> None:
        journal = self.gateway.journal
        if self.gateway.charger.sender is not None:
            raise RecoveryRequiredError("settings restoration was superseded during verification")
        self.require_normal_restoration(native)
        require_lifecycle_idle(self.gateway)
        with journal.atomic():
            self.save("complete", clear_intent={}, fault=None)
            journal.phase.complete()
        self.last_verified_at = 0

    # No unknown native profile or newly active session may release the independent limit during restoration.
    def require_restore_idle(self, native: HandoverEvidence) -> None:
        self.require(native, route="original", closed=True)
        require_lifecycle_idle(self.gateway)
        if not native.physical.upstream_connected:
            raise UnavailableError("original backend disconnected before native current restoration")
        originals = {resource.key for resource in self.book.baseline.resources}
        if any(resource.kind == "profile" or resource.key not in originals for resource in native.physical.resources):
            raise SecurityError("original backend has unreconciled resources before native current restoration")

    # Ordinary manufacturer charging may begin after the authorized restore; retain its real session and history.
    def require_normal_restoration(self, native: HandoverEvidence) -> None:
        journal = self.gateway.journal
        self.spec.require_normal(native, journal.identity, allow_unplugged=self._allow_unplugged("original"))
        if not native.physical.upstream_connected:
            raise SecurityError("normal manufacturer settings and native connection remain unverified")
        self.book.check_originals(native.physical)
        original = journal.get("native_bounded_handover", {}).get("original_history", [])
        audit_history(journal, self.spec.digest, list(native.history), self.gateway.policy.allow_local_start)
        owned = {row[0] for row in journal.db.execute("SELECT key FROM trial_resources")}
        original_keys = {resource.key for resource in self.book.baseline.resources}
        original_ids = {row["transactionId"] for row in original}
        local_ids = {row[0] for row in journal.db.execute("SELECT local FROM transactions")}
        ordinary_ids = {native.physical.native_transaction_id} if native.physical.transaction_open else set()
        ordinary_ids.update(
            row["transactionId"]
            for row in native.history
            if row["transactionId"] not in original_ids | local_ids
            and type(row.get("startTime")) is int
            and type(row.get("stopTime")) is int
            and row["stopTime"] > row["startTime"] > 0
            and row.get("connectorId") == 1
        )
        for resource in native.physical.resources:
            if resource.key in owned:
                raise SecurityError("an owned trial profile reappeared after restoration")
            if resource.key in original_keys:
                continue
            if resource.kind != "profile" or (
                resource.canonical.get("purpose") != "TxProfile"
                or resource.canonical.get("transaction") not in ordinary_ids
                or resource.canonical.get("connector") != 1
                or resource.canonical.get("kind") != "Relative"
                or resource.canonical.get("stack") != 1
                or resource.canonical.get("unit") != "A"
                or resource.canonical.get("limit", 100) > 32
                or resource.canonical.get("phases") != 1
            ):
                raise SecurityError("normal restoration contains an unexplained native profile")
