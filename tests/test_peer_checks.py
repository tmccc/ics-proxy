"""Exercise the simulated devices independently of the controller under test."""

import asyncio
from types import SimpleNamespace

import pytest

from ics_proxy_core.commands import set_charging_profile
from tests.peer_checks import CloudTransactions, finish_reader
from tests.process_helpers import ServiceProcess
from tests.prototype_firmware import Firmware


# Intent: Refuse a Stop targeting a different or malformed transaction.
# Why: A fake charger that always stops hides wrong-session control.
def test_stop_requires_the_actual_charger_transaction():
    device = Firmware()
    device.active, device.requested_current = 17, 16
    for wrong in (18, None, 17.0):
        assert device.answer("RemoteStopTransaction", {"transactionId": wrong}) == {"status": "Rejected"}
        assert device.current == 16
    assert device.answer("RemoteStopTransaction", {"transactionId": 17}) == {"status": "Accepted"}
    assert device.current == 0 and device.active == 17


# Intent: Reject unsupported units and scope combinations.
# Why: Silently installing an invalid profile could simulate a false zero.
def test_profile_scope_and_units_cannot_be_silently_reinterpreted():
    device = Firmware()
    tx = set_charging_profile(1, "TxProfile", 6, 4, transaction_id=18)
    assert device.answer("SetChargingProfile", tx)["status"] == "Rejected"
    device.active = 17
    assert device.answer("SetChargingProfile", tx)["status"] == "Rejected"
    wrong = set_charging_profile(1, "ChargePointMaxProfile", 0, 3)
    assert device.answer("SetChargingProfile", wrong)["status"] == "Rejected"
    watts = set_charging_profile(0, "ChargePointMaxProfile", 6, 3)
    watts["csChargingProfiles"]["chargingSchedule"]["chargingRateUnit"] = "W"
    assert device.answer("SetChargingProfile", watts)["status"] == "NotSupported"
    assert not device.profiles and device.effective_limit() == 32
    assert device.answer("NoSuchAction", {})["status"] == "NotSupported"
    device.active = 18
    assert device.answer("SetChargingProfile", tx)["status"] == "Accepted"
    assert device.effective_limit() == 6
    assert device.answer("ClearChargingProfile", {"connectorId": 0})["status"] == "Unknown"
    assert device.answer("ClearChargingProfile", {"chargingProfilePurpose": "TxProfile"})["status"] == "Accepted"
    assert not device.profiles


# Intent: Compare cloud reports to the backend's own allocations and prior replies.
# Why: Local and cloud transaction numbers belong to different lifecycles.
@pytest.mark.parametrize("action", ["MeterValues", "StopTransaction"])
def test_backend_distinguishes_allocated_closed_and_replayed_ids(action):
    cloud = CloudTransactions()
    allocated = cloud.allocate("first", {"meterStart": 0})
    assert cloud.allocate("first", {"meterStart": 0}) == allocated
    report = {"transactionId": allocated}
    cloud.check_report("meter", "MeterValues", report)
    cloud.check_report("station", "MeterValues", {})
    cloud.check_report("end", "StopTransaction", report)
    new = cloud.allocate("second", {"meterStart": 10})
    assert new != allocated
    cloud.check_report("end", "StopTransaction", report)
    with pytest.raises(AssertionError):
        cloud.check_report("end", "StopTransaction", {"transactionId": new})
    for invalid in (allocated, new + 1):
        assert cloud.report_error("bad", action, {"transactionId": invalid})
    with pytest.raises(ExceptionGroup, match="unexpected cloud reports"):
        cloud.assert_reports()
    assert cloud.open == {new}


# Intent: Propagate reader failure after cleanup.
# Why: A background exception can otherwise hide a missing assertion.
async def test_reader_failure_survives_teardown():
    # Make the reader fail before its owner starts teardown.
    async def broken():
        raise KeyError("unmatched reply")

    reader = asyncio.create_task(broken())
    await asyncio.wait({reader})
    with pytest.raises(KeyError, match="unmatched reply"):
        await finish_reader(reader)


# Intent: Fail teardown after an unexpected exit or a forced kill.
# Why: Test completion must include the service shutdown outcome.
@pytest.mark.parametrize("hung", [False, True])
async def test_process_fixture_rejects_failed_or_forced_shutdown(hung):
    class Process:
        returncode = None
        pid = 1

        # Model a failed exit or a process ignoring termination.
        def terminate(self):
            if not hung:
                self.returncode = 3

        # Record the exit of a forcibly stopped child.
        def kill(self):
            self.returncode = -9

        # Force the timeout branch without a real delay.
        async def wait(self):
            if self.returncode is None:
                raise TimeoutError
            return self.returncode

    # Record cleanup even when the exit classification fails.
    async def disconnect():
        state.disconnected = True

    state = SimpleNamespace(process=Process(), generation=1, kills=[], disconnect=disconnect)
    with pytest.raises(AssertionError, match="unexpected service exit"):
        await ServiceProcess.close(state)
    assert state.disconnected and state.process.returncode == (-9 if hung else 3)


# Intent: preserve cancellation of a fixture owner while it waits for the peer reader to finish.
# Why: the reader and its caller can both receive cancellation during the same cleanup.
async def test_reader_teardown_preserves_caller_cancellation():
    started, retiring = asyncio.Event(), asyncio.Event()

    # Stay in cleanup until the outer cancellation also reaches this reader.
    async def read():
        started.set()
        try:
            await asyncio.Future()
        finally:
            retiring.set()
            await asyncio.Future()

    reader = asyncio.create_task(read())
    await started.wait()
    owner = asyncio.create_task(finish_reader(reader))
    await asyncio.wait_for(retiring.wait(), 2)
    owner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await owner
    assert reader.cancelled()
