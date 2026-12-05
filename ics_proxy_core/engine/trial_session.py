# Modified for the standalone iCS proxy repository.
"""Dormant preflight and an explicitly started, standalone commissioning session; no Home Assistant imports."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import stat
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from ..constants import HUB_PROFILE_ID, MANAGED_DEFAULT_CURRENT_A
from .command_processor import CommandPriority
from .gateway import Gateway
from .local_control import join_retirement, recover_unreported_local_start
from .managed_current import managed_current_ceiling
from .managed_denial_faults import GENERIC
from .native_bounded import NativeBoundedSpec, NativeReadinessError, readiness_decision
from .native_bounded_handover import NativeBoundedHandover
from .native_faults import (
    MEASURED_FAULT,
    STATION_CEILING_LOST,
    MeasuredOutputLimitError,
    NativeContentError,
    _NativeMeasurementError,
    diagnostic_type,
)
from .native_history import ORIGINAL_HISTORY_OMISSION, STARTUP_HISTORY_OMISSION, MissingOriginalHistoryError
from .native_history_recovery import history_recovery_idle, matches_history_fault
from .native_http import NativeTransportUnavailableError
from .policy import Policy
from .recovery_contracts import require_allowed
from .rpc import IntroductionDeferredError, UnavailableError
from .runtime import ConnectionRuntime, RuntimeSettings
from .security import SecurityError, StaleEvidenceError
from .station import StationChoice, StationDiscovery
from .stop_settlement import settle_saved_stop_rejections
from .store import Journal, RecoveryRequiredError, encoded, fingerprint
from .trial_bootstrap import require_trial_bootstrap
from .trial_config import PreparedTLS, TrialConfig, prepare_tls, private_json
from .trial_evidence import NativeObserver
from .trial_handover_evidence import HandoverEvidence, ObserveHandover
from .trial_resources import Baseline, ResourceBook
from .trial_transport import TrialTransport

if TYPE_CHECKING:
    from .managed_session_stop import ManagedSessionStop


@dataclass(frozen=True)
class ManagedRefusal:
    """A proved introduction refusal retained until its diagnostic and restrictive latch commit together."""

    classification: str
    diagnostic: dict[str, Any]


# State must be protected before SQLite creates any side files; preflight itself creates nothing.
def validate_state_path(path: Path) -> None:
    try:
        parent = path.parent.lstat()
        if not stat.S_ISDIR(parent.st_mode) or parent.st_uid != os.getuid() or stat.S_IMODE(parent.st_mode) & 0o077:
            raise ValueError
        for suffix in ("", ".lock", "-wal", "-shm", "-journal"):
            candidate = Path(str(path) + suffix)
            if candidate.exists() or candidate.is_symlink():
                info = candidate.lstat()
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_nlink != 1
                    or info.st_uid != os.getuid()
                    or stat.S_IMODE(info.st_mode) & 0o077
                ):
                    raise ValueError
    except OSError, ValueError:
        raise SecurityError(
            "trial journal requires an owned private directory and private regular state files without hard links"
        ) from None


# Replace a private data file atomically without following an existing destination symlink.
def save_private(path: Path, value: Any) -> None:
    validate_state_path(path)
    temporary = path.parent / (".trial-" + uuid.uuid4().hex)
    try:
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, "w") as stream:
            json.dump(value, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        temporary.unlink(missing_ok=True)


@dataclass(repr=False)
class PreparedNative:
    """Private configuration and the native observer used without an OCPP transport."""

    config: TrialConfig
    baseline: Baseline
    observer: NativeObserver


@dataclass(repr=False)
class PreparedTrial(PreparedNative):
    """Full service preparation includes the TLS identities of both OCPP peers."""

    tls: PreparedTLS

    # Return only readiness classifications, never endpoints, identities, tag values or file contents.
    def summary(self) -> dict[str, Any]:
        return {
            "offline_preflight_passed": True,
            "network_contacted": False,
            "hardware_admission_verified": False,
            "hardware_ceiling_verified": False,
            "original_resources": len(self.baseline.resources),
            "original_profiles": sum(resource.kind == "profile" for resource in self.baseline.resources),
            "new_profile_writes_blocked": any(resource.kind == "profile" for resource in self.baseline.resources),
            "ceiling_a": 6,
            "station_profile": StationChoice(
                self.config.station_profile_kind, self.config.station_stack_level, self.config.station_profile_start
            ).value(),
            "station_capability_discovery_required": True,
            "fresh_native_check_required_at_start": True,
        }


# Validate the files used by native operations without requiring an unused OCPP certificate.
def preflight_native(path: Path) -> PreparedNative:
    config = TrialConfig.load(path)
    validate_state_path(config.journal)
    baseline = Baseline.parse(private_json(config.baseline))
    if baseline.identity_digest != fingerprint(config.identity):
        raise SecurityError("trial baseline identity does not match configuration")
    return PreparedNative(config, baseline, NativeObserver(config))


# Fully validate both OCPP endpoints before constructing a listener or journal.
def preflight(path: Path) -> PreparedTrial:
    native = preflight_native(path)
    return PreparedTrial(native.config, native.baseline, native.observer, prepare_tls(native.config))


# Give startup and the managed controller the same persisted service identity.
def managed_service_mode(spec: NativeBoundedSpec) -> dict[str, str | bool]:
    return {"mode": "app_schedule", "spec_digest": spec.digest, "local_start": False}


# Refuse retired installations under the journal lock before normalizing interrupted operations.
def require_supported_installation(
    db: sqlite3.Connection, spec: NativeBoundedSpec, *, allow_local_start: bool | None = None
) -> None:
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'").fetchone():
        if allow_local_start is not None:
            require_trial_bootstrap(db, baseline_missing=True, phase_missing=True)
        return
    metadata = {
        key: json.loads(value)
        for key, value in db.execute(
            "SELECT key,value FROM meta WHERE key IN "
            "('connected_handover','native_bounded_handover','trial_phase','trial_baseline','managed_mode',"
            "'managed_control_intent','managed_current_capability','native_history_policy')"
        )
    }
    retired = metadata.get("connected_handover")
    if retired is not None and (not isinstance(retired, dict) or retired.get("stage") != "complete"):
        raise SecurityError("retired vehicle-pause handover requires its original recovery implementation")
    native = metadata.get("native_bounded_handover")
    if not native and metadata.get("trial_phase") not in (None, "prepared"):
        raise RecoveryRequiredError("an existing ordinary journal cannot acquire connected admission")
    if native and (not isinstance(native, dict) or native.get("spec") != spec.value()):
        raise SecurityError("native bounded specification changed across process replacement")
    managed = metadata.get("managed_mode")
    if allow_local_start is not None:
        # A surviving managed journal cannot revert to ordinary commissioning if its mode row is lost.
        if managed is None and (
            {"managed_mode", "managed_control_intent", "managed_current_capability", "native_history_policy"}
            & metadata.keys()
            or db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' "
                "AND name IN ('managed_requests','managed_current_requests')"
            ).fetchone()
        ):
            raise SecurityError("managed journal requires its saved local Start restriction and exact specification")
        if managed is not None and (
            allow_local_start
            or not isinstance(managed, dict)
            or managed.get("local_start") is not False
            or managed != managed_service_mode(spec)
        ):
            raise SecurityError("managed journal requires its saved local Start restriction and exact specification")
        require_trial_bootstrap(
            db,
            baseline_missing=metadata.get("trial_baseline") is None,
            phase_missing=metadata.get("trial_phase") is None,
        )


# Check the exact installation under the journal lock before any normalisation, including in offline tools.
def open_native_journal(
    path: Path,
    identity: str,
    spec: NativeBoundedSpec,
    *,
    allow_local_start: bool | None = None,
    require_existing: bool = False,
) -> Journal:
    return Journal(
        path,
        identity,
        check_existing=lambda db: require_supported_installation(db, spec, allow_local_start=allow_local_start),
        require_existing=require_existing,
    )


class TrialSession:
    """Only explicit start opens sockets; expiry/shutdown leaves a hold rather than silently rolling back a live car."""

    # Require the native specification explicitly; observation overrides remain confined to isolated test peers.
    def __init__(
        self,
        prepared: PreparedTrial,
        settings: RuntimeSettings | None = None,
        *,
        native_bounded: NativeBoundedSpec,
        handover_observe: ObserveHandover | None = None,
        allow_local_start: bool = True,
        allow_unplugged_native: bool = False,
        require_existing_journal: bool = False,
    ) -> None:
        if not isinstance(native_bounded, NativeBoundedSpec):
            raise SecurityError("session requires an explicit native bounded specification")
        if type(allow_unplugged_native) is not bool or allow_unplugged_native and allow_local_start:
            raise SecurityError("unplugged native monitoring requires bounded mode and disabled local Start")
        self.prepared = prepared
        config = prepared.config
        self.journal = open_native_journal(
            config.journal,
            config.identity,
            native_bounded,
            allow_local_start=allow_local_start,
            require_existing=require_existing_journal,
        )
        try:
            self.book = ResourceBook(self.journal, prepared.baseline)
            policy = Policy(
                max_current_a=managed_current_ceiling(self.journal, native_bounded),
                allowed_tags=config.local_tags,
                trust_vendor_start_tags=True,
                strict_cloud_authorization=True,
                allow_local_start=allow_local_start,
                owner_start_tag=config.owner_start_tag if not allow_local_start else None,
                local_stack_level=config.station_stack_level,
                extensions={
                    ("IoCharger", name): mode
                    for name, mode in (
                        ("getTransaction", "read"),
                        ("setTransaction", "write"),
                        ("delayStop", "write"),
                    )
                },
            )
            self.gateway = Gateway(self.journal, policy, timeout=5)
            processor = self.gateway.use_command_processor()
            self._station_inventory = (sum(r.kind == "profile" for r in prepared.baseline.resources), False)
            self.station = StationDiscovery(
                self.journal,
                StationChoice(config.station_profile_kind, config.station_stack_level, config.station_profile_start),
                lambda: self._station_inventory,
                commands=processor,
            )
            self.gateway.controls.prepare_station = self.station.prepare_result
            self.gateway.controls.station_missing = self.book.station_ceiling_lost
            self.gateway.charger.before_send = self.book.before_send
            self.gateway.charger.after_result = self.book.after_result
            actual_settings = settings or RuntimeSettings(boot_probe_after=10)
            transport = TrialTransport(config, prepared.tls, actual_settings)
            self.runtime = ConnectionRuntime(self.gateway, transport, actual_settings, self._before_ceiling)
            self.runtime.vendor_enabled = lambda: (
                self.journal.phase.read().active
                or self.journal.phase.read().held
                and (
                    self.gateway.controls.ready
                    or self.book.station_ceiling_lost()
                    and self.journal.get("managed_mode")
                    and fingerprint(self.journal.get("boot")) == native_bounded.boot_digest
                )
            )
            # Reconfirming zero can briefly invalidate readiness without revoking an established lifecycle channel.
            self.runtime.vendor_session_enabled = lambda: self.journal.phase.read().supervised
            self.native_bounded = NativeBoundedHandover(
                self.gateway,
                self.book,
                handover_observe or prepared.observer.observe_handover,
                native_bounded,
                StationChoice(config.station_profile_kind, config.station_stack_level, config.station_profile_start),
                observe_profiles=prepared.observer.observe_profiles,
                allow_unplugged=allow_unplugged_native,
            )
            self.native_bounded.introduction_service_pending = lambda: self.runtime.introduction_pending
            self.gateway.controls.require_retained_station = self.native_bounded.require_retained_station
            self.gateway.stop_zero_evidence = self.native_bounded
            self.gateway.charger.validate_send = self.native_bounded.validate_send
            self.connected_cleanup_only = False
            self._introduction_refusal: ManagedRefusal | None = None
            self._introduction_refused_epoch: int | None = None
            self.runtime.ceiling_enabled = lambda: not self.connected_cleanup_only
        except BaseException:
            self.journal.close()
            raise
        self.started = False
        self.closed = False
        self.closing = False
        self._closing_task: asyncio.Task[None] | None = None
        self.final_status: dict[str, Any] | None = None
        self.managed_session_stop: ManagedSessionStop | None = None

    # Never classify native profile bytes while their actual outgoing Set/Clear response is still unresolved.
    def _resource_mutation_inflight(self) -> bool:
        return bool(self.gateway.charger._pending) and self.gateway.charger.diagnostics.action in (
            "SetChargingProfile",
            "ClearChargingProfile",
        )

    # Reaudit the explicit native-bound mode on every real charger introduction, retaining cleanup-only startup.
    async def _before_ceiling(self) -> None:
        if self._introduction_refusal is not None:
            self._persist_introduction_refusal()
        if self._introduction_refused_epoch == self.gateway._charger_epoch and self.journal.fault.latched():
            raise UnavailableError("native bounded introduction remains terminally refused for this connection")
        try:
            if self.connected_cleanup_only:
                try:
                    native = await self.native_bounded.read(closed=True)
                except (NativeTransportUnavailableError, StaleEvidenceError) as error:
                    raise IntroductionDeferredError("cleanup introduction awaits fresh native evidence") from error

                # Confirm cleanup introduction against the actual native inventory and current Boot.
                def confirm_cleanup() -> None:
                    present = self.book.owned_present(native.physical)
                    self.book.require_zero_station(present)
                    if not self.gateway.current_boot_seen(self.gateway._charger_epoch):
                        raise SecurityError("bounded cleanup introduction needs actual Boot")

                self.gateway.decide(confirm_cleanup, priority=CommandPriority.RESTRICT)
                return
            try:
                selected = self._commissioned_selection()
            except sqlite3.Error as storage:
                raise IntroductionDeferredError("selected current awaits required journal storage") from storage
            try:
                native = await self.native_bounded.introduce(selected_current=selected)
            except _NativeMeasurementError as error:
                try:
                    refusal = self._measured_refusal(error, selected)
                except sqlite3.Error as storage:
                    raise IntroductionDeferredError("measurement proof awaits required journal storage") from storage
                self._introduction_refused_epoch = self.gateway._charger_epoch
                self._introduction_refusal = refusal
                self._persist_introduction_refusal()
                return
            self._station_inventory = (
                sum(resource.kind == "profile" for resource in native.physical.resources),
                any(resource.key == f"profile:{HUB_PROFILE_ID}" for resource in native.physical.resources),
            )
        except (SecurityError, RecoveryRequiredError) as error:
            if self.journal.get("managed_mode"):
                self._introduction_refused_epoch = self.gateway._charger_epoch
                self._introduction_refusal = self._native_refusal(error)
                self._persist_introduction_refusal()
            self.journal.phase.block_unless_cleanup()
            raise UnavailableError("native bounded introduction failed; positive controls remain blocked") from None

    # Startup and charger introduction use the same persisted diagnostic for a strict native refusal.
    @staticmethod
    def _native_refusal(error: Exception) -> ManagedRefusal:
        diagnostic = {"type": diagnostic_type(error), "detail": str(error)[:1024], "at_epoch": time.time()}
        if isinstance(error, MissingOriginalHistoryError):
            diagnostic["source"] = ORIGINAL_HISTORY_OMISSION
        return ManagedRefusal(
            "native_authority_or_preservation_failed",
            diagnostic,
        )

    # Retry only the failed atomic publication, retaining the proved refusal even if the device changes meanwhile.
    def _persist_introduction_refusal(self) -> None:
        refusal = self._introduction_refusal
        if refusal is None:
            return
        self.gateway.controls.invalidate()
        try:
            self.gateway.controls.decisions.latch_fault(refusal.classification, diagnostic=refusal.diagnostic)
        except sqlite3.Error as error:
            raise IntroductionDeferredError("strict introduction refusal awaits durable diagnostic") from error
        self._introduction_refusal = None
        raise UnavailableError("native bounded introduction failed; positive controls remain blocked")

    # Use the last settled current before ordinary recovery can hide an excessive measurement behind zero.
    def _commissioned_selection(self) -> int | None:
        j, spec = self.journal, self.native_bounded.spec
        if not j.get("managed_mode") or not j.get("trial_binding") or j.phase.starting:
            return None
        change = j.current_change.read()
        selected = (
            change.value.get("previous_a", MANAGED_DEFAULT_CURRENT_A)
            if change.selecting
            else j.get("control", {}).get("resume_limit", MANAGED_DEFAULT_CURRENT_A)
        )
        if (
            type(selected) not in (int, float)
            or not 6 <= selected <= managed_current_ceiling(j, spec)
            or int(selected) != selected
        ):
            raise SecurityError("persisted selected current is malformed")
        return int(selected)

    # A measured excess on this exact installation can open only the path to its existing protective zero.
    def _measured_refusal(self, error: _NativeMeasurementError, selected: int | None) -> ManagedRefusal:
        j, native = self.journal, self.native_bounded
        sample, spec = error.native, native.spec
        if selected != self._commissioned_selection():
            raise IntroductionDeferredError("current selection changed during measurement proof")
        if (
            selected is None
            or not native.commissioned_binding_matches(sample)
            or error.authority != native.authority()
            or error.sequence != native.last_resolved_read
            or not sample.physical.transaction_open
        ):
            raise error
        require_allowed(readiness_decision(sample, False, native.allow_unplugged))
        native.require_known_session(sample)
        present = self.book.owned_present(sample.physical)
        if self.book.station_ceiling_lost():
            # The listener can receive actual Boot and Stop evidence without recreating the missing profile.
            return ManagedRefusal(STATION_CEILING_LOST, {"type": "StationCeilingLost", "at_epoch": time.time()})
        receipt = j.db.execute(
            "SELECT state,confirmed FROM trial_resources WHERE key=?", (f"profile:{HUB_PROFILE_ID}",)
        ).fetchone()
        if receipt is None or receipt["state"] != "confirmed":
            raise error
        station = next(
            (
                resource
                for resource in present
                if resource.identifier == HUB_PROFILE_ID and encoded(resource.canonical) == receipt["confirmed"]
            ),
            None,
        )
        if station is None:
            raise error
        try:
            # Reconnect reserves zero before the charger has changed its previously confirmed profile.
            native.require_selected_output(sample, retained_ceiling=min(selected, station.canonical["limit"]))
        except NativeContentError as refusal:
            return self._native_refusal(refusal)
        measured = error.measured.selected(selected) if managed_current_ceiling(j, spec) == 32 else error.measured
        failure = MeasuredOutputLimitError(sample, measured, spec.digest, selected)
        return ManagedRefusal(
            MEASURED_FAULT,
            {
                "type": diagnostic_type(failure),
                "detail": str(failure),
                "at_epoch": time.time(),
                "cause": failure.cause,
            },
        )

    # A listener failure before the first Boot leaves an admission with no physical or lifecycle authority.
    def _first_listener_pending(self) -> bool:
        j = self.journal
        return (
            not self.started
            and j.phase.read().active
            and j.phase.starting is True
            and j.get("native_bounded_handover", {}).get("stage") == "admitted"
            and j.get("trial_binding") is None
            and j.get("boot") is None
            and j.get("managed_current_capability") is None
            and j.control.read().explicit_local_hold
            and not j.fault.latched()
            and j.db.execute(
                "SELECT 1 FROM trial_resources UNION ALL SELECT 1 FROM mutations "
                "UNION ALL SELECT 1 FROM transactions UNION ALL SELECT 1 FROM outbox LIMIT 1"
            ).fetchone()
            is None
        )

    # Verify native admission or recovery before the listener opens; actual Boot still establishes readiness.
    async def start(self) -> None:
        phase = self.journal.phase.read()
        if not self.started and self.journal.get("managed_mode"):
            recover_unreported_local_start(self.journal)
        if phase.value == "prepared":
            await self.native_bounded.admit()
        elif self._first_listener_pending():
            native = await self.native_bounded.read(closed=True, initial=True, allow_original_route=True)
            self.gateway.decide(
                lambda: self._accept_startup_observation(native, first_listener=True), priority=CommandPriority.RESTRICT
            )
        elif phase.supervised:
            selected = self._commissioned_selection()
            known_local = (
                self.native_bounded.recovery_closing_local() if self.journal.get("trial_binding") is not None else None
            )
            try:
                try:
                    native = await self.native_bounded.read(selected_current=selected, closing_local=known_local)
                except NativeTransportUnavailableError, StaleEvidenceError, UnavailableError:
                    if not self.journal.get("managed_mode") or not self.journal.get("trial_binding"):
                        raise
                    # Retry a brief outage for an installed proxy while still requiring a complete startup audit.
                    await asyncio.sleep(0.25)
                    native = await self.native_bounded.read(selected_current=selected, closing_local=known_local)
            except _NativeMeasurementError as error:
                refusal = self._measured_refusal(error, selected)
                self.gateway.controls.decisions.latch_fault(refusal.classification, diagnostic=refusal.diagnostic)
            except MissingOriginalHistoryError as error:
                j = self.journal
                if j.get("managed_mode") and j.get("trial_binding"):
                    if not self.started:
                        try:
                            self.gateway.decide(self._settle_cold_history_replies)
                        except sqlite3.Error:
                            if j.db.in_transaction:
                                raise
                            raise error from None  # The unresolved receipt still prevents a history-only repair.
                    if not j.fault.read({}) and history_recovery_idle(
                        j, retain_queued_reports=True, allow_closed_stop_receipts=True
                    ):
                        refusal = self._native_refusal(error)
                        diagnostic = {**refusal.diagnostic, "source": STARTUP_HISTORY_OMISSION}
                        self.gateway.controls.decisions.latch_fault(refusal.classification, diagnostic=diagnostic)
                raise
            else:
                self.gateway.decide(lambda: self._accept_startup_observation(native), priority=CommandPriority.RESTRICT)
        elif phase.value == "rollback":
            native = await self.native_bounded.read(closed=True)
            if not self.book.owned_present(native.physical):
                return
            self.connected_cleanup_only = True
        else:
            raise RecoveryRequiredError("native bounded restoration requires no new listener")
        await self.runtime.start()
        self.started = True

    # A saved acknowledgement can retire its own late Start fault before history recovery checks the remaining queue.
    def _settle_cold_history_replies(self) -> None:
        j = self.journal
        fault, failure = j.fault.read({}), j.get("managed_native_failure", {})
        late_token = fault.get("late_delivery_token")
        if (
            not fault
            or matches_history_fault(fault, failure)
            or (
                fault.get("classification") == GENERIC
                and late_token is not None
                and (head := j.next_delivery()) is not None
                and head.action == "StartTransaction"
                and head.state == "ambiguous"
                and head.token == late_token
            )
        ):
            self.runtime.settle_saved_delivery(cold_history=True)
        fault = j.fault.read({})
        if not fault or matches_history_fault(fault, failure):
            settle_saved_stop_rejections(j)

    # Publish startup's checked session and restrictive hold through the shared owner.
    def _accept_startup_observation(self, native: HandoverEvidence, *, first_listener: bool = False) -> None:
        if first_listener and not self._first_listener_pending():
            raise UnavailableError("first listener recovery was superseded")
        route = self.native_bounded.initial_listener_route(native) if first_listener else "trial"
        self.gateway.controls.decisions.recovery.accept_startup(self, native, route=route)

    # A small explicit operator interface keeps all controls inside the original gateway ownership rules.
    async def command(self, value: dict[str, Any]) -> dict[str, Any]:
        if set(value) != {"command"} or not isinstance(value["command"], str):
            raise SecurityError("trial command fields are invalid")
        command = value["command"]
        if command == "status":
            return {
                **self.book.status(),
                "charger_connected": self.runtime.status.charger_connected,
                "vendor_connected": self.runtime.status.vendor_connected,
                "effective_ceiling_confirmed": self.gateway.controls.ready,
                "native_bounded_handover": self.native_bounded.status(),
                "station_capabilities": self.station.snapshot(),
                "boot_observed": self.gateway.current_boot_seen(self.gateway._charger_epoch),
                "vendor_registered": self.runtime.vendor_registered,
                "delivery_blocked": self.runtime.status.delivery_blocked,
                "failure_classification": self.runtime.status.last_failure,
                "protocol_diagnostics": {
                    "vendor_attempts": self.runtime.status.vendor_attempts,
                    "vendor_sessions_opened": self.runtime.status.reconnects,
                    "vendor_rpc": self.gateway.vendor.diagnostics.snapshot(),
                    "charger_rpc": self.gateway.charger.diagnostics.snapshot(),
                    "vendor_fault": self.runtime.status.vendor_fault.snapshot(),
                    "charger_fault": self.runtime.status.charger_fault.snapshot(),
                },
                "local_hold": bool(self.journal.get("control", {}).get("inhibit")),
                "local_outcome_uncertain": bool(self.journal.get("control", {}).get("uncertain")),
                "pending_lifecycle_events": self.journal.db.execute(
                    "SELECT COUNT(*) FROM outbox WHERE action IN ('StartTransaction','StopTransaction')"
                ).fetchone()[0],
                "retained_observations": self.journal.db.execute(
                    "SELECT COUNT(*) FROM outbox WHERE action NOT IN ('StartTransaction','StopTransaction')"
                ).fetchone()[0],
            }
        if command == "stop":
            await self.gateway.stop()
            return {"stop_requested": True, "transaction_still_open": self.journal.active() is not None}
        if command == "native-bounded-handover":
            return await self.native_bounded.cleanup(self.runtime.stop_vendor)
        if command == "native-bounded-resume":
            return await self.native_bounded.resume()
        if command == "start":
            self.journal.require_allocation()
            if self.journal.phase.starting or not self.gateway.controls.ready:
                raise RecoveryRequiredError("local Start requires the current verified trial ceiling")
            tags = self.prepared.config.local_tags
            if len(tags) != 1:
                raise SecurityError("local trial start requires exactly one explicitly approved owner tag")
            await self.gateway.start(next(iter(tags)))
            return {"start_requested": True, "ceiling_a": 6}
        if command == "release":
            if self.journal.phase.starting or not self.gateway.controls.ready:
                raise RecoveryRequiredError("release requires the current verified trial ceiling")
            await self.gateway.release()
            return {"local_owner_released": True, "ceiling_a": 6}
        raise SecurityError("trial command is not supported")

    # Shutdown never removes an unverified hold; even a journal failure must retire both transport paths.
    async def close(self) -> None:
        if self._closing_task is None:
            self.closing = True
            self._closing_task = asyncio.create_task(self._close_owned())
        elif self._closing_task.done() and not self.closed:
            # A previous retirement deadline left the journal with its current owner. Retry cleanup only.
            self._closing_task = asyncio.create_task(self._finish_close(verified=False, uncertain=True))
        await join_retirement(self._closing_task)

    # A single owned close retires every journal user before closing SQLite, including under repeated cancellation.
    async def _close_owned(self) -> None:
        if self.closed:
            return
        self.closing = True
        uncertain = False
        verified = False
        attempt = uuid.uuid4().hex
        try:
            if self.started and self.journal.phase.read().supervised:
                try:
                    local = self.gateway.controls.decisions.shutdown_target()
                    try:
                        await self._request_shutdown_stop(attempt, local)
                    finally:
                        await self._wait_for_shutdown_closure(attempt, local)
                    self._record_shutdown_outcome(attempt, "verified")
                    verified = True
                except Exception:
                    # This outer cleanup boundary records only uncertainty, never protocol bodies or exception text.
                    uncertain = True
                    try:
                        self._record_shutdown_outcome(attempt, "uncertain")
                    except Exception:
                        # Failed state storage cannot skip socket retirement or falsely establish a successful Stop.
                        uncertain = True
        finally:
            await self._finish_close(verified=verified, uncertain=uncertain)

    # Release the journal only after runtime retirement and final receipt settlement.
    async def _finish_close(self, *, verified: bool, uncertain: bool) -> None:
        # A failed runtime retirement can still have journal users. Keep the database and owner lock until a
        # complete retirement succeeds, and make status printable even if SQLite is no longer available.
        self.final_status = {
            "running": False,
            "phase": "unavailable",
            "shutdown_uncertain": True,
            "shutdown_attempt_uncertain": True,
        }
        await self.runtime.close()
        try:
            self.gateway.decide(self._settle_shutdown_receipts, priority=CommandPriority.SHUTDOWN)
            status = await self.command({"command": "status"})
            status.update(
                running=False,
                shutdown_attempt_uncertain=not verified,
                shutdown_uncertain=uncertain or bool(self.journal.get("trial_shutdown_uncertain")),
            )
            self.final_status = status
        except Exception:
            pass  # Retain the conservative status when final bookkeeping cannot finish.
        finally:
            self.journal.close()
            self.closed = True

    # Route final Stop through the owner while the charger receiver can still report closure.
    async def _request_shutdown_stop(self, attempt: str, local: int | None) -> None:
        gateway = self.gateway
        if not self.journal.get("managed_mode"):
            await gateway.stop()
            return
        await gateway.controls.decisions.stop_for_shutdown(gateway, self.native_bounded, attempt, local)

    # Keep the receiver alive to journal the real Stop, even if confirming zero failed.
    async def _wait_for_shutdown_closure(self, attempt: str, stopping_local: int | None) -> None:
        managed = bool(self.journal.get("managed_mode"))
        late = await self._wait_for_shutdown_reports(stopping_local, accept_late_start=managed)
        if late is not None:
            try:
                await self._request_shutdown_stop(attempt, late)
            finally:
                await self._wait_for_shutdown_reports(late, accept_late_start=False)

    # Publish the owner's final decision while the journal is still open.
    def _record_shutdown_outcome(self, attempt: str, state: Literal["verified", "uncertain"]) -> None:
        self.gateway.controls.decisions.record_shutdown_outcome(self.gateway, attempt, state)

    # Wait for closure and verified zero, or return a late Start so shutdown can Stop it explicitly.
    async def _wait_for_shutdown_reports(self, stopping_local: int | None, *, accept_late_start: bool) -> int | None:
        async with asyncio.timeout(5):
            while True:
                late, settled = self.gateway.controls.decisions.shutdown_report_progress(
                    self.gateway, stopping_local, accept_late_start=accept_late_start
                )
                if late is not None:
                    return late
                if settled:
                    break
                await asyncio.sleep(0.05)
            if self.journal.get("managed_mode"):
                await self._verify_shutdown_hold(stopping_local)
        return None

    # The charger can report Stop before its independent native session has closed.
    async def _verify_shutdown_hold(self, local: int | None) -> None:
        while True:
            try:
                native = await self.native_bounded.read(closed=True, owned=True)
            except (
                NativeReadinessError,
                NativeTransportUnavailableError,
                StaleEvidenceError,
                UnavailableError,
                _NativeMeasurementError,
            ):
                await asyncio.sleep(0.05)
                continue

            # Checkpoint the independent observation while a matching charger reply can still arrive.
            def verify() -> None:
                self.gateway.controls.decisions.require_shutdown_zero(self.native_bounded, native, local)
                self._settle_shutdown_receipts(native)

            self.gateway.decide(verify, priority=CommandPriority.SHUTDOWN)
            return

    # The final pass uses the retained observation once the charger has retired all reply windows.
    def _settle_shutdown_receipts(self, native: HandoverEvidence | None = None) -> None:
        if self.managed_session_stop is None:
            return
        try:
            if native is None:
                self.managed_session_stop.expire()
            else:
                self.managed_session_stop.observed(native)
        except sqlite3.Error:
            pass  # Keep the result of the independently verified shutdown even if a receipt write failed.
