"""Validate lifecycle observations before acknowledging or storing them."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any

from .policy import DeniedError, integer
from .store import ConflictError, Journal, RecoveryRequiredError

OBSERVATION_ACTIONS = (
    "StatusNotification",
    "MeterValues",
    "FirmwareStatusNotification",
    "DiagnosticsStatusNotification",
)

STATUSES = frozenset(
    {
        "Available",
        "Preparing",
        "Charging",
        "SuspendedEV",
        "SuspendedEVSE",
        "Finishing",
        "Reserved",
        "Unavailable",
        "Faulted",
    }
)
CONNECTOR_ERRORS = frozenset(
    {
        "ConnectorLockFailure",
        "EVCommunicationError",
        "GroundFailure",
        "HighTemperature",
        "InternalError",
        "LocalListConflict",
        "NoError",
        "OtherError",
        "OverCurrentFailure",
        "OverVoltage",
        "PowerMeterFailure",
        "PowerSwitchFailure",
        "ReaderFailure",
        "ResetFailure",
        "UnderVoltage",
        "WeakSignal",
    }
)
REPORT_STATUSES = {
    "FirmwareStatusNotification": frozenset(
        {"Downloaded", "DownloadFailed", "Downloading", "Idle", "InstallationFailed", "Installing", "Installed"}
    ),
    "DiagnosticsStatusNotification": frozenset({"Idle", "Uploaded", "UploadFailed", "Uploading"}),
}
SAMPLE_CHOICES = {
    "context": frozenset(
        {
            "Interruption.Begin",
            "Interruption.End",
            "Sample.Clock",
            "Sample.Periodic",
            "Transaction.Begin",
            "Transaction.End",
            "Trigger",
            "Other",
        }
    ),
    "measurand": frozenset(
        {
            "Current.Export",
            "Current.Import",
            "Current.Offered",
            "Energy.Active.Export.Register",
            "Energy.Active.Import.Register",
            "Energy.Reactive.Export.Register",
            "Energy.Reactive.Import.Register",
            "Energy.Active.Export.Interval",
            "Energy.Active.Import.Interval",
            "Energy.Reactive.Export.Interval",
            "Energy.Reactive.Import.Interval",
            "Frequency",
            "Power.Active.Export",
            "Power.Active.Import",
            "Power.Factor",
            "Power.Offered",
            "Power.Reactive.Export",
            "Power.Reactive.Import",
            "RPM",
            "SoC",
            "Temperature",
            "Voltage",
        }
    ),
    "phase": frozenset({"L1", "L2", "L3", "N", "L1-N", "L2-N", "L3-N", "L1-L2", "L2-L3", "L3-L1"}),
    "location": frozenset({"Body", "Cable", "EV", "Inlet", "Outlet"}),
    # Retain both OCPP's legacy spelling and the spelling sent by this charger.
    "unit": frozenset(
        {
            "Wh",
            "kWh",
            "varh",
            "kvarh",
            "W",
            "kW",
            "VA",
            "kVA",
            "var",
            "kvar",
            "A",
            "V",
            "K",
            "Celcius",
            "Celsius",
            "Fahrenheit",
            "Percent",
        }
    ),
}


# Only literal string values can match an enumerated observation field.
def one_of(value: Any, choices: frozenset[str]) -> bool:
    return isinstance(value, str) and value in choices


# Reject naive or malformed timestamps; old event time is kept separate from receive time.
def event_time(value: Any) -> datetime:
    if not isinstance(value, str):
        raise DeniedError("timestamp must be a timezone-aware string")
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise DeniedError("invalid event timestamp") from None
    if result.tzinfo is None:
        raise DeniedError("event timestamp requires a timezone")
    try:
        return result.astimezone(UTC)
    except OverflowError, ValueError:
        raise DeniedError("event timestamp is outside the supported UTC range") from None


# Prevent a malformed but acknowledged record from poisoning all subsequent cloud delivery.
def validate_observation(
    action: str,
    payload: dict[str, Any],
    journal: Journal,
    *,
    check_history: bool = True,
    check_protocol_choices: bool = True,
) -> None:
    if action == "StatusNotification":
        integer(payload.get("connectorId"), maximum=1)
        error = payload.get("errorCode")
        if not one_of(payload.get("status"), STATUSES) or (
            not isinstance(error, str) or check_protocol_choices and error not in CONNECTOR_ERRORS
        ):
            raise DeniedError("invalid connector status")
        if "timestamp" in payload:
            event_time(payload["timestamp"])
    elif action == "MeterValues":
        integer(payload.get("connectorId"), maximum=1)
        if "transactionId" in payload and not check_history:
            integer(payload["transactionId"])
        if "transactionId" in payload and check_history:
            local = integer(payload["transactionId"])
            transaction = journal.db.execute(
                "SELECT local,stop,vendor FROM transactions WHERE local=?", (local,)
            ).fetchone()
            if transaction is None:
                raise ConflictError("meter names an unknown local transaction")
            if transaction["stop"] is not None and not journal.is_owner_session(local):
                if journal.unmapped_cloud_sessions(after_local=local).fetchone() is not None:
                    raise RecoveryRequiredError("historical meter awaits the later session's cloud identity")
                if (
                    transaction["vendor"] is not None
                    and journal.db.execute(
                        "SELECT 1 FROM transactions WHERE local>? AND vendor=? LIMIT 1", (local, transaction["vendor"])
                    ).fetchone()
                ):
                    raise ConflictError("historical meter cannot name a reused cloud transaction")
        rows = payload.get("meterValue")
        if not isinstance(rows, list) or not 1 <= len(rows) <= 128:
            raise DeniedError("invalid meter rows")
        for row in rows:
            if not isinstance(row, dict):
                raise DeniedError("invalid meter row")
            event_time(row.get("timestamp"))
            samples = row.get("sampledValue")
            if not isinstance(samples, list) or not 1 <= len(samples) <= 128:
                raise DeniedError("invalid meter samples")
            for sample in samples:
                if not isinstance(sample, dict) or not isinstance(sample.get("value"), str):
                    raise DeniedError("invalid meter sample")
                if check_protocol_choices and any(
                    field in sample and not one_of(sample[field], choices) for field, choices in SAMPLE_CHOICES.items()
                ):
                    raise DeniedError("invalid meter sample metadata")
                representation = sample.get("format", "Raw")
                # Signed measurements are forwarded intact; only raw measurements are numeric.
                if representation == "SignedData" and sample["value"].strip():
                    continue
                if representation != "Raw":
                    raise DeniedError("invalid meter sample format")
                try:
                    value = float(sample["value"])
                except ValueError:
                    raise DeniedError("invalid numeric sample") from None
                if not math.isfinite(value) or abs(value) > 1e15:
                    raise DeniedError("meter sample is not finite or bounded")
    else:
        status = payload.get("status")
        if not isinstance(status, str) or (
            check_protocol_choices and action in REPORT_STATUSES and status not in REPORT_STATUSES[action]
        ):
            raise DeniedError("invalid firmware/diagnostic status")
