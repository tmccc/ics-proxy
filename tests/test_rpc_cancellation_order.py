"""Cancellation must leave the next restrictive command first and prevent an unsent Start."""

import asyncio

import pytest

from ics_proxy_core.engine.rpc import Peer, PriorityGate
from tests.runtime_rig import until


# Intent: Cancel the priority head before and after the gate wakes it.
# Why: The remaining Stop must still take priority over cloud traffic.
@pytest.mark.parametrize("cancel_first", [True, False])
async def test_cancelled_priority_head_wakes_next_stop_before_cloud(cancel_first):
    gate = PriorityGate()
    order = []

    # Record acquisition order rather than task creation order.
    async def enter(name, priority):
        async with gate.enter(priority):
            order.append(name)

    async with asyncio.TaskGroup() as group:
        async with gate.enter(5):
            queue = (
                [("head", 0), ("cloud", 10), ("next", 0)] if cancel_first else [("cloud", 10), ("next", 1), ("head", 0)]
            )
            for i, (name, priority) in enumerate(queue, 1):
                waiter = group.create_task(enter(name, priority))
                if name == "head":
                    task = waiter
                await until(lambda: len(gate._waiting) == i)
            if cancel_first:
                task.cancel()
                await until(task.done)
        if not cancel_first:
            # Release notified cloud and next first. Cancelling the head must wake both again.
            task.cancel()
        await until(lambda: len(order) == 2, timeout=1)
    assert task.cancelled()
    assert order == ["next", "cloud"]
    assert not gate._waiting and not gate.busy and not gate.restrictive_waiting.is_set()


# Intent: Cancel during cleanup of an otherwise successful validation.
# Why: The cancelled Start must never reach the sender.
async def test_cancel_during_successful_validation_cleanup_prevents_start(monkeypatch):
    peer = Peer("charger", 2)
    entered, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    sent = []

    # Hold cleanup until the test cancels the caller.
    async def restrictive_wait():
        entered.set()
        try:
            await asyncio.Future()
        finally:
            cleaning.set()
            await release.wait()

    # Complete validation while cleanup is still pending.
    async def validate(action, payload):
        await entered.wait()

    # Record any unwanted dispatch beyond validation.
    async def send(raw):
        sent.append(raw)

    monkeypatch.setattr(peer.gate.restrictive_waiting, "wait", restrictive_wait)
    peer.sender, peer.validate_send = send, validate
    call = asyncio.create_task(peer.call("RemoteStartTransaction", {"idTag": "TEST"}, priority=1))
    try:
        await asyncio.wait_for(cleaning.wait(), 2)
        call.cancel()
    finally:
        release.set()
        if not cleaning.is_set():
            call.cancel()
        result = (await asyncio.gather(call, return_exceptions=True))[0]
    assert not sent
    assert isinstance(result, asyncio.CancelledError)
    assert not peer._pending and not peer.gate.busy
