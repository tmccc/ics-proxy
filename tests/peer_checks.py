"""Assertions at the independent loopback peers, including their asynchronous teardown."""

from __future__ import annotations

import asyncio
from typing import Any

from websockets.exceptions import ConnectionClosed

from ics_proxy_core.frames import build_call_error


class CloudTransactions:
    """Allocate and close transactions solely from frames seen at this single-connector backend."""

    # Keep allocations and Stop history independent of the proxy journal.
    def __init__(self) -> None:
        self.next_vendor = 9000
        self.unexpected: list[AssertionError] = []
        self.starts: dict[str, tuple[dict[str, Any], int]] = {}
        self.open: set[int] = set()
        self.expected_late_meters: list[dict[str, Any]] = []
        self.stops: dict[str, dict[str, Any]] = {}

    # Return the same allocation only for an exact Start replay.
    def allocate(self, token: str, body: dict[str, Any]) -> int:
        if token in self.starts:
            original, allocated = self.starts[token]
            assert body == original, "Start retry changed its payload"
            return allocated
        self.next_vendor += 1
        self.starts[token] = body, self.next_vendor
        self.open.add(self.next_vendor)
        return self.next_vendor

    def report_error(self, token: str, action: str, body: dict[str, Any]) -> str | None:
        """Send a definite refusal and also fail the test outside the WebSocket handler."""
        try:
            self.check_report(token, action, body)
        except AssertionError as error:
            self.unexpected.append(error)
            return build_call_error(token, "PropertyConstraintViolation", "unknown or changed transaction")
        return None

    # Surface any recorded protocol failures after the connection has retired.
    def assert_reports(self) -> None:
        if self.unexpected:
            raise ExceptionGroup("unexpected cloud reports", self.unexpected)

    # Require an independently allocated session or a previously accepted exact replay.
    def check_report(self, token: str, action: str, body: dict[str, Any]) -> None:
        if action == "MeterValues" and "transactionId" not in body:
            return
        if action not in ("MeterValues", "StopTransaction"):
            return
        if action == "StopTransaction" and token in self.stops:
            assert self.stops[token] == body, "Stop retry changed its payload"
            return
        target = body.get("transactionId")
        assert type(target) is int, (action, target)
        if action == "MeterValues" and body in self.expected_late_meters:
            assert any(stop["transactionId"] == target for stop in self.stops.values())
            return
        assert target in self.open, (action, target, self.open)
        if action == "StopTransaction":
            self.stops[token] = body
            self.open.remove(target)


async def finish_reader(reader: asyncio.Task[None]) -> None:
    """Surface a failed reader even if it finished before teardown started."""
    owner = asyncio.current_task()
    pending = owner.cancelling() if owner else 0
    reader.cancel()
    try:
        await reader
    except asyncio.CancelledError:
        if not reader.cancelled() or (owner and owner.cancelling() > pending):
            raise
    except ConnectionClosed:
        # Crash and reconnect scenarios intentionally retire an open WebSocket.
        pass
