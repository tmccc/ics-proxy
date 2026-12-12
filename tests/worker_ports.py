"""Coordinate planned loopback listeners across test processes in the same network namespace."""

import errno
import socket
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager


@contextmanager
def listener_port_factory(worker: int) -> Iterator[Callable[[], int]]:
    """Keep each planned port leased until its test finishes, including while a peer restarts."""
    if not 0 <= worker < 20:
        raise ValueError("test worker index outside its allocated pool")
    ports = iter(range(14000 + worker * 500, 14500 + worker * 500))
    with ExitStack() as leases:
        # All our planners claim the matching UDP number before probing TCP. This leaves TCP free
        # for the real listener and coordinates independent jobs even with different scratch roots.
        def allocate() -> int:
            for port in ports:
                address = ("127.0.0.1", port)
                with ExitStack() as attempt:
                    lease = attempt.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
                    try:
                        lease.bind(address)
                        with socket.socket() as probe:
                            probe.bind(address)
                    except OSError as error:
                        if error.errno in (errno.EADDRINUSE, errno.EACCES):
                            continue
                        raise
                    leases.enter_context(attempt.pop_all())
                    return port
            raise RuntimeError("no free worker listener port")

        yield allocate
