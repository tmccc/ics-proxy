"""Ordered read-only checks for managed Start admission."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

from .connection_scope import control_scope_matches
from .managed_facts import ManagedFacts
from .managed_release_wait import queued_known_stops
from .policy import DeniedError

if TYPE_CHECKING:
    from .managed_charging import ManagedCharging
    from .store import Journal
    from .trial_handover_evidence import HandoverEvidence


ACTIVE = frozenset({"armed", "starting", "awaiting_power", "charging", "running", "stopping"})


# Select the local identity at admission when the vendor registration is unavailable.
def offline_owner_tag(charging: ManagedCharging) -> str | None:
    session = charging.controller.session
    return None if session.runtime.vendor_registered else session.gateway.policy.owner_start_tag


# Let only an offline Start using the dedicated owner identity defer known Stop delivery.
def owner_start_can_defer_stops(charging: ManagedCharging, tag: str | None) -> bool:
    session = charging.controller.session
    return (
        tag is not None
        and offline_owner_tag(charging) == tag
        and not session.runtime.status.delivery_blocked
        and not session.gateway.vendor_call_blocks_owner_start()
        and queued_known_stops(charging.journal)
    )


# A dedicated owner identity must stay separate from every saved native plan.
def owner_tag_separate(native: HandoverEvidence, tag: str) -> bool:
    plans = None if native.saved_schedule is None else native.saved_schedule.get("planList")
    return isinstance(plans, list) and all(
        isinstance(plan, dict) and str(plan.get("idTag", "")).casefold() != tag.casefold() for plan in plans
    )


# Check the same lease at the charger boundary and in its nested authorization or lifecycle report.
def owner_start_seconds(
    charging: ManagedCharging, tag: str, *, request_id: str | None = None, issued: bool = False
) -> int | None:
    lease, journal = charging.lease, charging.journal
    gateway = charging.controller.session.gateway
    if (
        lease is None
        or not lease.normal
        or lease.source != "local"
        or lease.owner_start_tag is None
        or lease.owner_start_tag.casefold() != tag.casefold()
        or not gateway.policy.is_owner_start_tag(tag)
        or not issued
        and request_id != lease.identifier
    ):
        return None
    try:
        charging.guard(lease)
    except DeniedError:
        return None
    if issued:
        receipt, control = journal.starts.receipt(), journal.get("control", {})
        expected_limit = 0 if receipt.get("held_at_zero") is True else lease.current_a
        if (
            lease.start_scope is None
            or not control_scope_matches(gateway, (lease.start_scope, lease.control_revision))
            or journal.active() is not None
            or not gateway.controls.ready
            or gateway.controls.desired() != expected_limit
            or control.get("start_pending") is not True
            or not journal.starts.pending_owner_tag(tag)
            or receipt.get("request_id") != lease.identifier
            or receipt.get("ticket") != control.get("ticket")
        ):
            return None
    remaining = int(lease.deadline - time.monotonic())
    return remaining if remaining > 0 else None


def start_refusal(
    journal: Journal,
    charging: ManagedCharging,
    native: HandoverEvidence | None,
    *,
    local: bool,
    normal: bool,
) -> str | None:
    """Return the first failed prerequisite for status or admission."""
    c, j = charging.controller, journal
    g = c.session.gateway
    facts = ManagedFacts(c)

    # First establish that the installation and current intent allow a Start.
    if c.stopping:
        return "service_stopping"
    if not (c.requests.intent().mode == "app" or normal and c.requests.intent().mode == "paused"):
        return "intent_not_startable"
    if j.fault.latched():
        return "fault_latched"
    if not j.phase.read().active:
        return "installation_not_active"
    if not g.controls.ready:
        return "station_ceiling_unconfirmed"
    desired_ceiling = g.controls.desired()
    expected_ceiling = 0 if c.requests.intent().mode == "paused" else c.current.selected()
    if desired_ceiling != expected_ceiling:
        return "station_ceiling_differs_from_selection"
    if not normal and c.current.selected() != 6:
        return "timed_test_requires_six_amperes"
    if c.current.pending():
        return "current_update_pending"

    # A normal Start may request fresh approval online before doing any charger work.
    if g.policy.allow_local_start:
        return "legacy_start_enabled"
    owner_tag = offline_owner_tag(charging) if normal and local else None
    if owner_tag is not None and native is not None and not owner_tag_separate(native, owner_tag):
        return "owner_tag_conflicts_with_schedule"
    if owner_tag is None and local and not any(g._local_start_allowed(tag) for tag in g.policy.allowed_tags):
        if not normal or charging.authorization_status() != "renewal_required":
            return "start_authorization_unavailable"

    # Outstanding commands and lifecycle reports can still change the session.
    if j.get("control", {}).get("uncertain"):
        return "control_uncertain"
    if j.get("control", {}).get("start_pending"):
        return "start_pending"
    if j.active() is not None:
        return "transaction_open"
    if j.get("vendor_start_grant"):
        return "vendor_start_pending"
    if not facts.cloud_queue_empty(lifecycle_only=normal) and not owner_start_can_defer_stops(charging, owner_tag):
        return "cloud_delivery_pending"
    if not facts.mutations_confirmed():
        return "mutation_unconfirmed"
    if c.requests.return_in_progress():
        return "return_pending"
    if not c.requests.has_capacity():
        return "request_capacity_exhausted"
    if charging.state().get("state") in ACTIVE:
        return "managed_start_active"

    # With a native sample, also require a freshly observed plugged-in, idle charger.
    if not facts.boot_current():
        return "boot_unconfirmed"
    if not normal and not c.session.runtime.vendor_registered:
        return "timed_test_requires_cloud"
    if native is None:
        return None
    if c.native.last_verified_at == 0 or not native.is_fresh(15):
        return "native_observation_stale"
    if native.physical.connection != "Plug":
        return "vehicle_not_plugged_in"
    if native.physical.transaction_open:
        return "native_transaction_open"
    if native.physical.power_w != 0:
        return "native_power_nonzero"
    return None
