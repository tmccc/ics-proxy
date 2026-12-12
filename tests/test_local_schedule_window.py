"""The local schedule uses only the commissioned plan and the configured civil time zone."""

from __future__ import annotations

import json
import ssl
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from ics_proxy_core.engine import schedule_clock
from ics_proxy_core.engine.local_schedule_window import ScheduleWindow, schedule_window
from ics_proxy_core.engine.security import SecurityError
from ics_proxy_core.engine.store import fingerprint
from ics_proxy_core.engine.trial_config import TrialConfig
from ics_proxy_core.engine.trial_evidence import Evidence
from ics_proxy_core.engine.trial_handover_evidence import HandoverEvidence
from ics_proxy_core.engine.trial_session import save_private
from tests.native_schedule_support import ORIGINAL_PLAN
from tests.tls_support import tls as tls
from tests.trial_helpers import config_files

ZONE = ZoneInfo("Europe/London")


# Intent: accept only Linux kernel states that indicate a synchronized clock.
# Why: a missing or unsynchronized clock cannot establish the civil-time Start window.
@pytest.mark.parametrize(
    ("state", "blocker"),
    [
        (None, "clock_check_unavailable"),
        (-1, "clock_check_unavailable"),
        (0, None),
        (4, None),
        (5, "clock_unsynchronized"),
        (6, "clock_check_unavailable"),
    ],
)
def test_host_clock_requires_valid_kernel_sync_state(monkeypatch, state: int | None, blocker: str | None) -> None:
    monkeypatch.setattr(schedule_clock, "_ntp_query", lambda: None if state is None else lambda: state)
    assert schedule_clock.host_clock_blocker() == blocker
    assert schedule_clock.host_clock_synchronized() is (blocker is None)


# Model the native schedule envelope communicated independently by the charger.
def evidence(*plans: dict[str, Any]) -> HandoverEvidence:
    schedule = {"planList": list(plans), "defaultEco": {"mode": "Fast"}}
    physical = Evidence(fingerprint("SYNTHETIC"), 0, "B", "Plug", 0, 0, False, "", ())
    return HandoverEvidence(
        physical,
        "",
        {},
        32,
        32,
        32,
        0,
        (0, 0, 0),
        (0, 0, 0, 0),
        (),
        saved_schedule_digest=fingerprint(schedule),
        saved_schedule=schedule,
    )


# Intent: include midnight and exclude 06:00 local time throughout the year.
# Why: the local tariff endpoints are the same civil times even when the clock changes within that window.
@pytest.mark.parametrize(("month", "day", "elapsed_hours"), [(11, 25, 6), (3, 29, 5), (10, 25, 7)])
def test_commissioned_window_uses_civil_endpoints(month: int, day: int, elapsed_hours: int) -> None:
    native = evidence(ORIGINAL_PLAN | {"limitCurrent": 160})
    starts_at = datetime(2026, month, day, 0, tzinfo=ZONE).timestamp()
    ends_at = datetime(2026, month, day, 6, tzinfo=ZONE).timestamp()
    expected = ScheduleWindow(
        ORIGINAL_PLAN["planId"],
        native.saved_schedule_digest,
        starts_at,
        ends_at,
        16,
        fingerprint(ORIGINAL_PLAN["idTag"].casefold()),
    )
    assert ends_at - starts_at == elapsed_hours * 3600
    assert schedule_window(native, native.saved_schedule_digest, ZONE.key, starts_at - 0.01) is None
    assert schedule_window(native, native.saved_schedule_digest, ZONE.key, starts_at) == expected
    assert schedule_window(native, native.saved_schedule_digest, ZONE.key, ends_at - 0.01) == expected
    assert schedule_window(native, native.saved_schedule_digest, ZONE.key, ends_at) is None


# Intent: recognize one exact 23:30 to 05:30 occurrence across midnight, year boundaries and UK clock changes.
# Why: the timer and duplicate-Start check must use the same end instant even on a five- or seven-hour night.
@pytest.mark.parametrize(
    ("morning", "hours"), [((2027, 1, 1), 6), ((2026, 3, 29), 5), ((2026, 10, 25), 7), ((2026, 7, 1), 6)]
)
def test_evening_plan_keeps_one_civil_window(morning: tuple[int, int, int], hours: int) -> None:
    native = evidence(ORIGINAL_PLAN | {"startTime": 1410})
    midnight = datetime(*morning, tzinfo=ZONE)
    start = (midnight - timedelta(minutes=30)).timestamp()
    end = midnight.replace(hour=5, minute=30).timestamp()
    assert end - start == hours * 3600
    window = schedule_window(native, native.saved_schedule_digest, ZONE.key, start)
    assert window is not None and (window.starts_at, window.ends_at) == (start, end)
    for stamp in (start - 0.01, end, end + 60):
        assert schedule_window(native, native.saved_schedule_digest, ZONE.key, stamp) is None
    for stamp in (midnight.timestamp(), start + 7200, start + 10800, end - 0.01):
        assert schedule_window(native, native.saved_schedule_digest, ZONE.key, stamp) == window
    assert schedule_window(native, evidence(ORIGINAL_PLAN).saved_schedule_digest, ZONE.key, start) is None


# Intent: open a shortened occurrence at the first real instant of a day whose midnight was skipped.
# Why: projecting midnight through the gap can overshoot when the clock jumps from the previous evening.
@pytest.mark.parametrize(
    ("timezone", "first", "elapsed_seconds"),
    [
        ("Africa/Cairo", (2026, 4, 24, 1, 0, 0), 5 * 3600),
        ("America/Toronto", (1919, 3, 31, 0, 30, 0), 5 * 3600 + 30 * 60),
        ("Africa/Monrovia", (1972, 1, 7, 0, 44, 30), 5 * 3600 + 15 * 60 + 30),
    ],
)
def test_skipped_midnight_starts_at_first_real_instant(
    timezone: str, first: tuple[int, int, int, int, int, int], elapsed_seconds: int
) -> None:
    native = evidence(ORIGINAL_PLAN)
    zone = ZoneInfo(timezone)
    starts_at = datetime(*first, tzinfo=zone).timestamp()
    ends_at = datetime(*first[:3], 6, tzinfo=zone).timestamp()
    expected = ScheduleWindow(
        ORIGINAL_PLAN["planId"],
        native.saved_schedule_digest,
        starts_at,
        ends_at,
        ORIGINAL_PLAN["limitCurrent"] / 10,
        fingerprint(ORIGINAL_PLAN["idTag"].casefold()),
    )
    assert ends_at - starts_at == elapsed_seconds
    assert schedule_window(native, native.saved_schedule_digest, zone.key, starts_at - 0.01) is None
    assert schedule_window(native, native.saved_schedule_digest, zone.key, starts_at) == expected
    assert schedule_window(native, native.saved_schedule_digest, zone.key, ends_at - 0.01) == expected
    assert schedule_window(native, native.saved_schedule_digest, zone.key, ends_at) is None


# Intent: treat both readings of a repeated midnight as one occurrence.
# Why: reentering midnight must never spend a second scheduled Start on the same civil date.
def test_repeated_midnight_keeps_the_first_occurrence() -> None:
    native = evidence(ORIGINAL_PLAN)
    zone = ZoneInfo("America/Havana")
    midnight = datetime(2025, 11, 2, tzinfo=zone)
    first, second = midnight.timestamp(), midnight.replace(fold=1).timestamp()
    assert second > first
    window = schedule_window(native, native.saved_schedule_digest, zone.key, first)
    assert window is not None and window.starts_at == first
    assert schedule_window(native, native.saved_schedule_digest, zone.key, second) == window


# Intent: leave overnight Start unavailable when the clock skips over 06:00.
# Why: the configured civil cutoff must exist before the proxy can offer current.
def test_skipped_cutoff_keeps_schedule_unavailable() -> None:
    native = evidence(ORIGINAL_PLAN)
    zone = ZoneInfo("Antarctica/Casey")
    cutoff = datetime(2018, 10, 7, 6, tzinfo=zone)
    assert datetime.fromtimestamp(cutoff.timestamp(), zone) != cutoff
    before_jump = datetime(2018, 10, 7, 3, tzinfo=zone).timestamp()
    assert schedule_window(native, native.saved_schedule_digest, zone.key, before_jump) is None


# Intent: refuse other plan shapes even when they are reflected in the commissioned digest supplied by the test.
# Why: the local fallback can enforce the known daily current and cutoff semantics for this native format.
@pytest.mark.parametrize(
    "change",
    [
        {"ConnectorId": True},
        {"startTime": 1},
        {"startTime": False},
        {"startTime": 1410.0},
        {"startTime": 1411},
        {"startTime": 1410, "stopValue": 361},
        {"stopModel": "Full"},
        {"stopValue": 359},
        {"kindType": "Relative"},
        {"recurring": 63},
        {"eco": "Eco"},
        {"limitCurrent": 321},
        {"limitCurrent": 59},
        {"maxEnergy": 1},
        {"idTag": ""},
        {"validTime": "2020-01-01"},
        {"unsupported": True},
    ],
)
def test_local_window_requires_the_supported_plan(change: dict[str, Any]) -> None:
    native = evidence(ORIGINAL_PLAN | change)
    midnight = datetime(2026, 11, 25, tzinfo=ZONE).timestamp()
    assert schedule_window(native, native.saved_schedule_digest, ZONE.key, midnight) is None


# Intent: require a unique original plan and its complete commissioned envelope.
# Why: a partial plan or stale digest cannot identify the local charging occurrence.
def test_local_window_checks_authoritative_schedule_digest() -> None:
    original = evidence(ORIGINAL_PLAN)
    changed_default = replace(original, saved_schedule={"planList": [ORIGINAL_PLAN], "defaultEco": {"mode": "Eco"}})
    midnight = datetime(2026, 11, 25, tzinfo=ZONE).timestamp()
    assert schedule_window(original, "0" * 64, ZONE.key, midnight) is None
    assert schedule_window(changed_default, original.saved_schedule_digest, ZONE.key, midnight) is None
    for native in (evidence(), evidence(ORIGINAL_PLAN, ORIGINAL_PLAN | {"planId": 10})):
        assert schedule_window(native, native.saved_schedule_digest, ZONE.key, midnight) is None


# Intent: load the private schedule setting through normal trial preflight.
# Why: a backward-compatible opt-in still needs a separately configured owner Start identity.
def test_local_schedule_configuration_is_optional(
    tmp_path: Path, tls: tuple[ssl.SSLContext, ssl.SSLContext, Path]
) -> None:
    old, path = config_files(tmp_path, 19876, 19877)
    assert old.owner_start_tag is None and old.owner_schedule_timezone is None
    original = json.loads(path.read_text())
    save_private(path, original | {"owner_schedule_timezone": ZONE.key})
    with pytest.raises(SecurityError, match="configured owner Start tag"):
        TrialConfig.load(path)
    save_private(path, original | {"owner_start_tag": "LOCAL_OWNER", "owner_schedule_timezone": ZONE.key})
    assert TrialConfig.load(path).owner_schedule_timezone == ZONE.key


# Intent: reject a malformed or unavailable time zone during private preflight.
# Why: the proxy may only use explicit civil time when both endpoints can be computed reliably.
@pytest.mark.parametrize("timezone", ["", "European/London", "/etc/localtime", True])
def test_local_schedule_configuration_requires_named_time_zone(
    tmp_path: Path, tls: tuple[ssl.SSLContext, ssl.SSLContext, Path], timezone: str | bool
) -> None:
    _, path = config_files(tmp_path, 19876, 19877)
    original = json.loads(path.read_text())
    save_private(path, original | {"owner_start_tag": "LOCAL_OWNER", "owner_schedule_timezone": timezone})
    with pytest.raises(SecurityError, match="named time zone"):
        TrialConfig.load(path)
