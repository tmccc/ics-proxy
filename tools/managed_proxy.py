#!/usr/bin/env python3
# Modified for the standalone iCS proxy repository.
"""Persistent owner app and schedule proxy service with guarded Start, Pause, Return and current controls."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import signal
import socket
import sqlite3
import stat
import sys
import time
from functools import partial
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ics_proxy_core.engine.local_control import join_retirement  # noqa: E402
from ics_proxy_core.engine.managed import ManagedController  # noqa: E402
from ics_proxy_core.engine.managed_api import ManagementServer, ManagementSettings  # noqa: E402
from ics_proxy_core.engine.managed_view import finite_number, health_snapshot, publish_poll  # noqa: E402
from ics_proxy_core.engine.policy import DeniedError  # noqa: E402
from ics_proxy_core.engine.schedule_clock import host_boottime, host_clock_epoch  # noqa: E402
from ics_proxy_core.engine.security import SecurityError  # noqa: E402
from ics_proxy_core.engine.store import RecoveryRequiredError  # noqa: E402
from ics_proxy_core.engine.trial_config import TrialConfig, file_identity, private_json  # noqa: E402
from ics_proxy_core.engine.trial_session import TrialSession, preflight, save_private  # noqa: E402
from tools.managed_incident import MAX_EVENT_BYTES, IncidentRecorder, identifier, incident_report  # noqa: E402
from tools.managed_reporting import Reporting, ReportWriter  # noqa: E402
from tools.managed_stop_incident import stop_incident_report  # noqa: E402
from tools.trial_proxy import native_spec  # noqa: E402

_SUPERVISION_POLL_SECONDS = 5
_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)


# The manager receives only short classified status; no protocol bodies, identities or credential paths are sent.
def notify(value: str) -> None:
    destination = os.environ.get("NOTIFY_SOCKET")
    if not destination:
        return
    address = "\0" + destination[1:] if destination.startswith("@") else destination
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as stream:
            stream.setblocking(False)
            stream.sendto(value.encode(), address)
    except OSError:
        pass  # Running outside a manager must not break the independent charger receiver.


# The extra mode input cannot alias any file the service writes or rotates.
def check_spec_path(config: TrialConfig, path: Path) -> None:
    if file_identity(path) in {file_identity(output) for output in config.output_paths()}:
        raise SecurityError("managed specification must not alias service outputs")


# Validate the opened event file before any append or rotation.
def _open_event_file(path: Path) -> tuple[int, int]:
    descriptor = os.open(path, os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise OSError("event output must be a regular file without hard links")
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor, info.st_size


# Keep bounded durable fault/state transitions beside the journal without storing private native bodies in logs.
def event(path: Path, value: dict[str, Any], *, maximum: int = 2 * 1024 * 1024) -> None:
    descriptor, size = _open_event_file(path)
    if size > maximum:
        os.close(descriptor)
        path.replace(path.with_suffix(path.suffix + ".1"))
        descriptor, size = _open_event_file(path)
    with os.fdopen(descriptor, "a") as stream:
        # Mark an incomplete last line invalid before appending fresh evidence.
        separator = "!\n" if size and os.pread(descriptor, 1, size - 1) != b"\n" else ""
        stream.write(separator + json.dumps(value, sort_keys=True) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


# Compare private freshness evidence only in the same boot and time namespace.
def _saved_ages(proof: object) -> tuple[float, float] | None:
    current, epoch = host_boottime(), host_clock_epoch()
    if current is None or epoch is None:
        return None
    if not isinstance(proof, dict) or proof.get("clock_epoch") != epoch:
        return math.inf, math.inf
    checked = finite_number(proof.get("checked_boottime"))
    native = finite_number(proof.get("native_observed_boottime"))
    if checked is None or not 0 <= checked <= current:
        return math.inf, math.inf
    return current - checked, current - native if native is not None and 0 <= native <= checked else math.inf


# Human/monitor checks read private status only: no connection, journal ownership or physical command is created.
def health(path: Path, now: float | None = None) -> dict[str, Any]:
    status = private_json(path)
    ages = _saved_ages(status.pop("elapsed_freshness", None))
    result = health_snapshot(status, now, elapsed_ages=ages or (math.inf, math.inf))
    if ages is None:
        result["health_blockers"].append("elapsed_clock_unavailable")
    return result


# Check the same management settings offline and at service startup.
def management_settings(config: TrialConfig, path: Path | None) -> ManagementSettings | None:
    if path is None:
        return None
    check_spec_path(config, path)
    management = ManagementSettings.load(path)
    check_spec_path(config, management.token_file)
    if management.token_file in (config.native_secret, config.incoming_secret, config.upstream_secret):
        raise SecurityError("management credential must be independent")
    if config.listener_host == "127.0.0.1" and config.listener_port == management.port:
        raise SecurityError("management and charger listeners require separate ports on loopback")
    return management


# Start one journal owner and retain the same zero/recovery/event semantics through every supervised replacement.
async def serve(config_path: Path, spec_path: Path, management_path: Path | None = None) -> int:
    prepared = preflight(config_path)
    check_spec_path(prepared.config, spec_path)
    spec = native_spec(spec_path, prepared)
    expires = prepared.tls.certificate_expires_at
    management = management_settings(prepared.config, management_path)
    session = TrialSession(prepared, native_bounded=spec, allow_local_start=False, allow_unplugged_native=True)
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    controller: ManagedController | None = None

    # Signal synchronously retires pending positive authority before asynchronous session shutdown starts.
    def request_stop() -> None:
        stopped.set()
        if controller is not None:
            try:
                controller.request_stop()
            except DeniedError, sqlite3.Error, OSError:
                pass  # A completed/frozen cleanup already has no positive managed release authority.

    for sig in _STOP_SIGNALS:
        loop.add_signal_handler(sig, request_stop)
    status_path = prepared.config.journal.with_suffix(".status.json")
    events_path = prepared.config.journal.with_suffix(".events.jsonl")
    started = time.time()
    clock_epoch = host_clock_epoch()
    reporting = Reporting(ROOT)
    writer: ReportWriter | None = None
    published: dict[str, Any] = {"running": True, "state": "starting"}
    api: ManagementServer | None = None
    incident: IncidentRecorder | None = None

    # Stamp health evidence at poll or shutdown completion, before the report waits for disk.
    def saved_status(
        value: dict[str, Any], checked_boottime: float | None, native_observed_boottime: object = None
    ) -> dict[str, Any]:
        return dict(
            value,
            elapsed_freshness={
                "clock_epoch": clock_epoch,
                "checked_boottime": checked_boottime,
                "native_observed_boottime": native_observed_boottime,
            },
        )

    # Retire all service users and publish the final report before propagating caller cancellation.
    async def retire() -> bool:
        notify("STOPPING=1\nSTATUS=Checking final charger hold")
        try:
            try:
                if api is not None:
                    await api.close()
            finally:
                try:
                    if controller is not None:
                        await controller.current.close()
                        await controller.charging.close()
                        await controller.session_stop.close()
                        if controller.pause_task is not None:
                            await asyncio.gather(controller.pause_task, return_exceptions=True)
                finally:
                    await session.close()
        finally:
            if incident is not None:
                incident.close()
            shutdown_uncertain = (session.final_status or {}).get("shutdown_attempt_uncertain") is not False
            if writer is not None:
                await writer.close(
                    saved_status(
                        {
                            "running": False,
                            "state": "stopped",
                            "checked_at": time.time(),
                            "pid": os.getpid(),
                            "shutdown_uncertain": shutdown_uncertain,
                        },
                        host_boottime(),
                    )
                )
            for sig in _STOP_SIGNALS:
                loop.remove_signal_handler(sig)
        return shutdown_uncertain

    try:
        if session.journal.phase.read().cleanup:
            raise RecoveryRequiredError("managed service cannot start after charger restoration has begun")
        ownership = None
        try:
            ownership = session.journal.retain_ownership()
            writer = ReportWriter(
                partial(
                    reporting.write, status_path=status_path, events_path=events_path, save=save_private, event=event
                ),
                ownership=ownership,
            )
        except OSError, RuntimeError:
            if ownership is not None:
                ownership.close()
            reporting.output_errors += 1
        await session.start()
        if not session.started:
            raise RecoveryRequiredError("managed startup requires an open charger listener")
        controller = ManagedController(session)
        try:
            incident = IncidentRecorder(prepared.config.incident_events, partial(event, maximum=MAX_EVENT_BYTES))
        except OSError, RuntimeError:
            pass  # Local evidence recording is optional even when its worker cannot start.
        if incident is not None:
            session.gateway.controls.incident_observer = incident.observe
        if management is not None:
            api = ManagementServer(management, controller, lambda: dict(published))
        notify("READY=1\nSTATUS=Waiting for verified charger and owner control")
        while not stopped.is_set():
            session.runtime.require_vendor_worker()
            if api is not None and api.server is None:
                try:
                    await api.start()
                except OSError:
                    pass  # Retry the optional loopback socket without retiring charger supervision.
            # Start the manager's full watchdog interval immediately before bounded supervision work.
            if not stopped.is_set():
                notify("WATCHDOG=1")
            status = await controller.tick()
            checked_boottime = host_boottime()
            native_observed_boottime = status.pop("native_observed_boottime", None)
            if api is not None:
                status["management_available"] = api.server is not None
            previous = reporting.previous
            published = publish_poll(
                controller, status, pid=os.getpid(), started=started, expires=expires, observe=reporting.observe
            )
            if writer is not None:
                writer.submit(saved_status(published, checked_boottime, native_observed_boottime))
            if reporting.previous != previous:
                notify("STATUS=App/schedule control: " + str(published.get("state")))
            # A stuck tick cannot renew the manager's watchdog until supervision makes progress.
            if not stopped.is_set():
                notify("WATCHDOG=1")
            try:
                await asyncio.wait_for(stopped.wait(), _SUPERVISION_POLL_SECONDS)
            except TimeoutError:
                pass
    finally:
        request_stop()
        shutdown_uncertain = await join_retirement(asyncio.create_task(retire()))
    return 2 if shutdown_uncertain else 0


# Explicit serve is the only networking action; other actions read local files.
def main(argv: list[str] | None = None) -> int:
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "serve", "health", "incident"))
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--native-bounded-spec", type=Path)
    parser.add_argument("--management-config", type=Path)
    parser.add_argument("--kind", choices=("start", "stop", "vendor-stop"), help="incident type (default: start)")
    parser.add_argument("--request-reference", help="redacted reference for a specific local Stop incident")
    args = parser.parse_args(argv)
    if args.kind is not None and args.action != "incident":
        parser.error("--kind applies to incident")
    if args.request_reference is not None and (args.kind != "stop" or identifier(args.request_reference) is None):
        parser.error("--request-reference requires --kind stop and a 32-character lowercase hexadecimal reference")
    try:
        if args.action == "incident":
            config = TrialConfig.load(args.config)
            if args.kind in (None, "start"):
                report = incident_report(config.journal, config.incident_events)
            else:
                report = stop_incident_report(
                    config.journal,
                    config.incident_events,
                    vendor=args.kind == "vendor-stop",
                    request_reference=args.request_reference,
                )
            print(json.dumps(report, sort_keys=True))
            return 0
        if args.action == "health":
            config = TrialConfig.load(args.config)
            result = health(config.journal.with_suffix(".status.json"))
            print(json.dumps(result, sort_keys=True))
            return 0 if result["healthy"] else 1
        if args.native_bounded_spec is None:
            raise ValueError("an explicit native bounded specification is required")
        if args.action == "check":
            prepared = preflight(args.config)
            check_spec_path(prepared.config, args.native_bounded_spec)
            native_spec(args.native_bounded_spec, prepared)
            management_settings(prepared.config, args.management_config)
            remaining = prepared.tls.certificate_expires_at - time.time()
            print(
                json.dumps(
                    {**prepared.summary(), "managed_mode": "app_schedule", "certificate_remaining_seconds": remaining}
                )
            )
            return 0
        return asyncio.run(serve(args.config, args.native_bounded_spec, args.management_config))
    except Exception as error:
        # The executable boundary exposes a classification only, never native responses, credentials or parser text.
        print(json.dumps({"managed_action_failed": type(error).__name__}), flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
