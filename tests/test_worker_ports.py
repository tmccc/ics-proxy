"""Parallel listener reservations must avoid automatic client ports and other active listeners."""

import errno
import socket
import subprocess
import sys
from pathlib import Path

import pytest

from tests.worker_ports import listener_port_factory


# Intent: two workers' planned listeners remain distinct and can really bind alongside ephemeral client allocation.
# Why: the full 20-worker qualification exposed a bind/release race in the default ephemeral port fixture.
@pytest.mark.parametrize("worker", [0, 15, 16, 19])
def test_worker_listener_ports_are_distinct_and_bindable(worker):
    with listener_port_factory(worker) as allocate, socket.socket() as listener, socket.socket() as client:
        first, second = allocate(), allocate()
        assert 14000 + worker * 500 <= first < second < 14500 + worker * 500
        listener.bind(("127.0.0.1", first))
        listener.listen()
        client.connect(("127.0.0.1", first))
        assert client.getsockname()[1] not in (first, second)
        with listener_port_factory(worker) as another:
            assert another() not in (first, second)
        with socket.socket() as following:
            following.bind(("127.0.0.1", second))


# Intent: an unsupported worker cannot silently overlap another worker's listener pool.
# Why: accidental reuse would reintroduce concurrency failures despite a valid isolated test case.
@pytest.mark.parametrize("worker", [-1, 20])
def test_worker_listener_scope_is_bounded(worker):
    with pytest.raises(ValueError, match="worker index"), listener_port_factory(worker):
        pytest.fail("invalid pool admitted")


# Intent: Plan two listeners from separate processes in the same pool before the first TCP bind.
# Why: The plans must stay distinct, and an abrupt exit must release the lease.
def test_concurrent_port_plans_survive_delayed_bind_and_worker_exit(monkeypatch):
    child = """
import os, socket, sys
from tools.offline_validate import network_guard
sys.addaudithook(network_guard)
from tests.worker_ports import listener_port_factory
with listener_port_factory(13) as allocate:
    planned = allocate()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", planned))
        print(planned, flush=True)
        os._exit(0)
"""
    # Inspect our own lease after teardown. A different worker can immediately claim a released port.
    leases = []
    bind = socket.socket.bind

    # Keep references to the actual UDP leases so teardown can be checked without rebinding.
    def track_lease(sock, address):
        bind(sock, address)
        if sock.type == socket.SOCK_DGRAM:
            leases.append(sock)

    monkeypatch.setattr(socket.socket, "bind", track_lease)
    with listener_port_factory(13) as allocate:
        first = allocate()
        result = subprocess.run(
            [sys.executable, "-B", "-c", child],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            check=True,
            timeout=15,
        )
        second = int(result.stdout)
        assert first != second
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", first))
        assert any(lease.fileno() >= 0 and lease.getsockname()[1] == first for lease in leases)
    assert all(lease.fileno() == -1 for lease in leases)


# Intent: Exhaust every listener port in one worker's pool.
# Why: A full pool must not spill over into a neighbouring worker's ports.
def test_worker_listener_pool_exhaustion(monkeypatch):
    attempts = []

    # Simulate a full listener pool and record every attempted port.
    def busy(_socket, address):
        attempts.append(address)
        raise OSError(errno.EADDRINUSE, "pool busy")

    monkeypatch.setattr(socket.socket, "bind", busy)
    with listener_port_factory(13) as allocate:
        with pytest.raises(RuntimeError, match="no free"):
            allocate()
    assert attempts == [("127.0.0.1", port) for port in range(20500, 21000)]
