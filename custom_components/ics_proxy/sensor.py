"""Measured power/current and bounded proxy session history."""

from __future__ import annotations

import math
from typing import Any

from homeassistant.components.sensor import SensorDeviceClass, SensorEntity, SensorStateClass
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import ExtraStoredData, RestoredExtraData, RestoreEntity

from . import ProxyEntry
from .coordinator import ProxyCoordinator
from .diagnostic_view import ORDINARY_CLOSURE, diagnostics, explanation, label
from .entity import ProxyEntity

VALUES = (
    ("power_w", "Charging power", "W", SensorDeviceClass.POWER),
    ("current_a", "Charging current", "A", SensorDeviceClass.CURRENT),
    ("native_limit_a", "Charger safety limit", "A", SensorDeviceClass.CURRENT),
    ("station_ceiling_a", "Local output limit", "A", SensorDeviceClass.CURRENT),
    ("control_mode", "Control mode", None, None),
    ("last_session_energy", "Last session energy", "kWh", SensorDeviceClass.ENERGY),
)
CONTROL_MODE_LABELS = {
    "pause_requested": "Pause requested",
    "return_requested": "Return requested",
    "updating_current": "Updating current",
    "start_pending": "Start pending",
    "starting_locally": "Starting locally",
    "stopping_locally": "Stopping locally",
    "local_charging": "Local charging",
    "local_session": "Local session",
    "local_test": "Local test",
    "app_test": "App test",
    "paused": "Paused locally",
    "app": "App / schedule",
    "app_offline": "App / schedule (cloud offline)",
    "attention": "Needs attention",
    "waiting": "Waiting for verification",
}
OVERNIGHT_START_BLOCKERS = {
    "clock_unsynchronized": "Automatic overnight Start is blocked because the proxy host clock is unsynchronized.",
    "clock_check_unavailable": (
        "Automatic overnight Start is blocked because the proxy could not check host clock synchronization."
    ),
}
NATIVE_CONTROL_MODES = frozenset(
    {
        "starting_locally",
        "stopping_locally",
        "local_charging",
        "local_session",
        "local_test",
        "app_test",
        "paused",
        "app",
        "app_offline",
    }
)


# Add the same stable set after every reload, independent of whether a vehicle or active session is present.
async def async_setup_entry(hass: HomeAssistant, entry: ProxyEntry, add_entities: AddEntitiesCallback) -> None:
    add_entities(
        [
            *(ProxySensor(entry.runtime_data, *description) for description in VALUES),
            DisplayCommandSensor(entry.runtime_data),
        ]
    )


class DisplayCommandSensor(ProxyEntity, SensorEntity, RestoreEntity):
    """Expose one versioned view for rendering and the live display controls."""

    # Give the display command state a stable entity identity across reloads.
    def __init__(self, coordinator: ProxyCoordinator) -> None:
        super().__init__(coordinator, "sensor", "display_command", "Display command")

    # Keep the entity readable so the display can render explicit unavailable feedback.
    @property
    def available(self) -> bool:
        return True

    # Expose the coordinator's current versioned display command view.
    @property
    def native_value(self) -> str:
        return self.coordinator.session_offers.state

    # Persist the owner and phase of an unfinished display action for reload feedback.
    @property
    def extra_restore_state_data(self) -> ExtraStoredData | None:
        pending = self.coordinator.session_offers.pending
        if pending is None:
            return None
        return RestoredExtraData(
            {"pending_owner": pending.binding.owner, "pending_feedback": pending.binding.pending_feedback}
        )

    # Restore feedback using the saved state and its ownership metadata together.
    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        last = await self.async_get_last_state()
        stored = await self.async_get_last_extra_data()
        if last is not None and stored is not None:
            data = stored.as_dict()
            self.coordinator.session_offers.restore_interrupted(
                last.state, data.get("pending_owner"), data.get("pending_feedback")
            )


class ProxySensor(ProxyEntity, SensorEntity):
    """No last-session meter value is treated as current power, and a finished record is not a cumulative total."""

    # State classes are limited to current measurements to avoid false long-term energy statistics.
    def __init__(self, coordinator: ProxyCoordinator, key: str, name: str, unit: str | None, device: Any) -> None:
        entity_key = "power" if key == "power_w" else "current" if key == "current_a" else key
        super().__init__(coordinator, "sensor", entity_key, name)
        self.key = key
        self._attr_native_unit_of_measurement = unit
        self._attr_device_class = device
        if unit is not None:
            self._attr_suggested_display_precision = (
                3 if key == "last_session_energy" else 1 if key == "current_a" else 0
            )
        if key in ("power_w", "current_a"):
            self._attr_state_class = SensorStateClass.MEASUREMENT

    # The latest charger session needs a fresh source too; otherwise an older session could masquerade as the newest.
    @property
    def available(self) -> bool:
        return super().available and (self.key == "control_mode" or self.native_fresh)

    # The service supplies facts; this layer adds only concise human-readable mode labels.
    @property
    def native_value(self) -> Any:
        data = self.coordinator.data
        if self.key == "control_mode":
            if not self.service_fresh:
                return CONTROL_MODE_LABELS["waiting"]
            if "control_mode" not in data:
                return self.legacy_control_mode()
            mode = data["control_mode"]
            if not isinstance(mode, str):
                mode = "waiting"
            if mode in NATIVE_CONTROL_MODES and not self.native_fresh:
                mode = "waiting"
            if (
                mode == "waiting"
                and data.get("state") in ("reconciling", "waiting_for_cloud")
                and data.get("desired_control") == "app"
                and self.coordinator.last_update_success
            ):
                detail = diagnostics(data.get("diagnostics"))
                if detail.get("closure_delivery_pending") is True:
                    return "Awaiting iCS acknowledgement"
                if ORDINARY_CLOSURE in detail.get("blockers", ()):
                    return "Verifying previous session closure"
            return CONTROL_MODE_LABELS.get(mode, CONTROL_MODE_LABELS["waiting"])
        if self.key == "last_session_energy":
            return data.get("last_session_energy_kwh")
        return data.get(self.key)

    # Older proxy versions supply the ingredient fields without an owner-facing mode.
    def legacy_control_mode(self) -> str:
        data = self.coordinator.data
        if data.get("desired_control") == "paused" and data.get("pause_pending") is True:
            return "Pause requested"
        if data.get("desired_control") == "paused" and data.get("return_pending") is True:
            return "Return requested"
        if data.get("fault") == "current_update_pending":
            return "Updating current"
        if data.get("fault") == "start_operation_pending":
            return "Start pending"
        local = data.get("local_charge")
        if isinstance(local, dict) and local.get("state") in ("starting", "awaiting_session", "running", "stopping"):
            if self.local_charge_progress is None:
                return "Waiting for verification"
            if local["state"] in ("starting", "awaiting_session"):
                return "Starting locally"
            if local["state"] == "stopping":
                return "Stopping locally"
            return "Local charging" if local["charging"] else "Local session"
        test = data.get("test_charge")
        if (
            isinstance(test, dict)
            and test.get("source") in ("local", "cloud")
            and test.get("state") in ("armed", "starting", "awaiting_power", "charging", "stopping")
        ):
            if self.charge_test_progress is None:
                return "Waiting for verification"
            return "Local test" if test["source"] == "local" else "App test"
        if data.get("desired_control") == "paused":
            hold_verified = data.get("local_hold_verified") is True and self.native_fresh
            return "Paused locally" if hold_verified else "Pause requested"
        if self.coordinator.fresh_local_healthy and data.get("owner_control_enabled") is True:
            return "App / schedule (cloud offline)" if data.get("cloud_connected") is False else "App / schedule"
        return "Needs attention" if data.get("state") in ("attention", "degraded") else "Waiting for verification"

    # Normal local sessions expose their verified lifecycle and charging fact, without a fabricated duration.
    @property
    def local_charge_progress(self) -> dict[str, Any] | None:
        value = self.coordinator.data.get("local_charge")
        if (
            not self.coordinator.fresh_local_healthy
            or not isinstance(value, dict)
            or value.get("state")
            not in ("starting", "awaiting_session", "running", "stopping", "completed", "interrupted", "failed")
            or type(value.get("charging")) is not bool
        ):
            return None
        return {key: value[key] for key in ("state", "charging")}

    # Keep the fixed test's public progress fields only while its independent health proof remains current.
    @property
    def charge_test_progress(self) -> dict[str, Any] | None:
        value = self.coordinator.data.get("test_charge")
        if not self.coordinator.fresh_healthy or not isinstance(value, dict):
            return None
        remaining = value.get("seconds_remaining")
        if (
            value.get("source") not in ("local", "cloud")
            or value.get("state")
            not in ("armed", "starting", "awaiting_power", "charging", "stopping", "completed", "interrupted")
            or type(value.get("duration_seconds")) is not int
            or value["duration_seconds"] != 120
            or type(remaining) not in (int, float)
            or not 0 <= remaining <= 120
            or not math.isfinite(remaining)
        ):
            return None
        return {key: value[key] for key in ("source", "state", "duration_seconds", "seconds_remaining")}

    # Test progress and bounded session summaries never expose protocol ids or other private server fields.
    @property
    def extra_state_attributes(self) -> dict[str, Any] | None:
        if self.key == "control_mode":
            detail = diagnostics(self.coordinator.data.get("diagnostics"))
            fresh = self.service_fresh and self.coordinator.last_update_success
            attributes = {
                "test_charge": self.charge_test_progress,
                "local_charge": self.local_charge_progress,
                "diagnostic_summary": explanation(
                    self.coordinator.data,
                    fresh=fresh,
                    native_fresh=self.native_fresh,
                    include_session_id=True,
                ),
                "diagnostic_details": {
                    key: detail[key]
                    for key in ("available", "original_fault", "blockers", "recovery", "pending_command_count")
                    if key in detail
                },
            }
            if fresh:
                for key in ("closure_stop_outcome", "closure_delivery_pending"):
                    if key in detail:
                        attributes["diagnostic_details"][key] = detail[key]
                # Journal history stays available independently of the charger's live readings.
                attributes["proxy_sessions"] = self.coordinator.data.get("sessions", [])
                blocker = label(self.coordinator.data.get("overnight_start_blocker"), OVERNIGHT_START_BLOCKERS)
                if blocker is not None:
                    attributes["overnight_start_blocker"] = OVERNIGHT_START_BLOCKERS[blocker]
            return attributes
        return (
            {
                "charger_sessions": self.coordinator.data.get("charger_sessions", []),
                "proxy_sessions": self.coordinator.data.get("sessions", []),
            }
            if self.key == "last_session_energy"
            else None
        )
