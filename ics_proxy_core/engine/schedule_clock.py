"""Read host clock evidence for local scheduling and saved status."""

from __future__ import annotations

import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from functools import cache
from pathlib import Path
from typing import Literal
from uuid import UUID

from .store import fingerprint

type ClockBlocker = Literal["clock_unsynchronized", "clock_check_unavailable"]

CHARGER_CLOCK_HOLDOVER_SECONDS = 30 * 60


class ChargerReplyClock:
    """Keep a short elapsed-time reference for the mandatory OCPP currentTime field."""

    # Keep an in-memory anchor shared by clock replies and present-time coverage checks.
    def __init__(self) -> None:
        self._anchor: tuple[float, datetime] | None = None
        self.source = "unobserved"

    # Use trusted wall time when available and bound the lifetime of an elapsed-time projection.
    def now(self) -> datetime:
        wall, elapsed = datetime.now(UTC), host_boottime()
        if host_clock_blocker() is None:
            self._anchor = (elapsed, wall) if elapsed is not None else None
            self.source = "synchronized"
            return wall
        if self._anchor is not None and elapsed is not None:
            sampled, trusted = self._anchor
            age = elapsed - sampled
            if 0 <= age <= CHARGER_CLOCK_HOLDOVER_SECONDS:
                self.source = "holdover"
                return trusted + timedelta(seconds=age)
        # A cold offline Boot still needs a time field to keep the charger available for restrictive control.
        self.source = "unverified"
        return wall


def host_clock_epoch() -> str | None:
    """Identify the boot and time namespace in which an elapsed reading was taken."""
    try:
        boot = UUID(Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip())
        namespace = Path("/proc/self/ns/time").stat()
    except OSError, ValueError:
        return None
    return fingerprint([boot.hex, namespace.st_dev, namespace.st_ino])


def host_boottime() -> float | None:
    """Read elapsed time since boot, including time spent suspended."""
    try:
        return time.clock_gettime(time.CLOCK_BOOTTIME)
    except AttributeError, OSError:
        return None


# Resolve the Linux clock query once so a platform without it can fail closed at admission.
@cache
def _ntp_query() -> Callable[[], int] | None:
    if sys.platform != "linux":
        return None
    try:
        from ctypes import CDLL, POINTER, Structure, c_int, c_int64

        query = CDLL(None).ntp_gettimex
    except AttributeError, ImportError, OSError:
        return None

    class NtpTimeval(Structure):
        # glibc writes a timeval and seven longs. Reserve the largest ABI layout because only the state is used.
        _fields_ = [("report", c_int64 * 9)]

    query.argtypes = (POINTER(NtpTimeval),)
    query.restype = c_int
    return lambda: query(NtpTimeval())


def host_clock_blocker() -> ClockBlocker | None:
    """Read current kernel NTP state without modifying the clock or waiting for a service."""
    query = _ntp_query()
    if query is None:
        return "clock_check_unavailable"
    state = query()
    # TIME_OK through TIME_WAIT include normal leap-second handling. TIME_ERROR is unsynchronized.
    if 0 <= state <= 4:
        return None
    return "clock_unsynchronized" if state == 5 else "clock_check_unavailable"


def host_clock_synchronized() -> bool:
    """Require a synchronized clock for automatic overnight Start."""
    return host_clock_blocker() is None
