# Modified for the standalone iCS proxy repository.
"""Independent fake physical charger and cloud over real TLS for commissioning."""

from __future__ import annotations

import asyncio
import copy
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from websockets.asyncio.client import connect
from websockets.asyncio.server import ServerConnection

from ics_proxy_core.engine.gateway import decode
from ics_proxy_core.engine.security import TRANSPORT_LOG
from ics_proxy_core.engine.store import fingerprint
from ics_proxy_core.engine.trial_allocation import observe_history
from ics_proxy_core.engine.trial_evidence import Evidence, Resource, native_profile_projection
from ics_proxy_core.engine.trial_session import TrialSession
from ics_proxy_core.frames import build_call, build_call_result
from tests.peer_checks import CloudTransactions
from tests.prototype_firmware import Firmware
from tests.prototype_rig import BOOT
from tests.trial_helpers import native_profile


# Produce fresh actual-looking metadata without treating fixture-shifted 2030 dates as the test clock.
def info(**changes: Any) -> dict[str, Any]:
    return {
        "status": "Accepted",
        "expiryDate": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
        "parentIdTag": "PARENT",
        **changes,
    }


class Bench(CloudTransactions):
    """Device and backend own their own state; neither reads the proxy's receipt table to fabricate effects."""

    # Keep one fake physical device alive across proxy process/session replacements.
    def __init__(self) -> None:
        super().__init__()
        self.firmware = Firmware()
        self.calls: list[list[Any]] = []
        self.sent_vendor_replies: list[list[Any]] = []
        self.configuration = "trial"
        self.cp, self.connection = "A", "Unplug"
        self.online = True
        self.remote_stop = asyncio.Event()
        self.stop_target: int | None = None
        self.replies: dict[str, asyncio.Future[list[Any]]] = {}
        self.reader: asyncio.Task[None] | None = None
        self.received_profiles: list[int] = []
        self.received_limits: list[float] = []
        self.device_calls: list[list[Any]] = []
        self.composite_reply_delay = 0.0
        self.observation_failure = False
        self.history: list[dict[str, Any]] = []
        self.boot_on_probe = False
        self.auto_boots = 0
        self.before_reply: Callable[[str, dict[str, Any]], Awaitable[None]] | None = None

    # Use the actual fake firmware's profile list as independent native inventory evidence.
    async def observe(self) -> Evidence:
        if self.observation_failure:
            raise OSError("synthetic native observation failure")
        resources = []
        for identifier, profile in self.firmware.profiles.items():
            connector = 0 if profile["chargingProfilePurpose"] == "ChargePointMaxProfile" else 1
            body = native_profile(profile, connector)
            resources.append(
                Resource(
                    "profile",
                    identifier,
                    body,
                    native_profile_projection(body, connector, body["purpose"], time.time()),
                )
            )
        resources.extend(
            Resource("plan", identifier, copy.deepcopy(body), {"unsupported": True})
            for identifier, body in self.firmware.plans.items()
        )
        return Evidence(
            fingerprint("OFFLINE001"),
            time.time(),
            self.cp,
            self.connection,
            self.firmware.current,
            self.firmware.current * 240,
            self.firmware.active is not None,
            fingerprint(self.configuration),
            tuple(resources),
            self.online,
            self.firmware.active,
            observe_history(self.history, "OFFLINE001", "HARDWARE001", time.time()),
        )

    # The fake cloud answers real correlated frames without sharing transaction mappings with the local gateway.
    async def vendor(self, connection: ServerConnection) -> None:
        async for raw in connection:
            frame = decode(raw)
            self.calls.append(frame)
            if frame[0] != 2:
                continue
            if frame[2] == "BootNotification":
                answer = {"status": "Accepted", "interval": 1, "currentTime": "2030-01-01T00:00:00Z"}
            elif frame[2] == "Authorize":
                answer = {"idTagInfo": info()}
            elif frame[2] == "StartTransaction":
                answer = {"transactionId": self.allocate(frame[1], frame[3]), "idTagInfo": info()}
            elif frame[2] == "Heartbeat":
                answer = {"currentTime": "2030-01-01T00:00:00Z"}
            else:
                if error := self.report_error(frame[1], frame[2], frame[3]):
                    await connection.send(error)
                    continue
                answer = {}
            await connection.send(build_call_result(frame[1], answer))
            self.sent_vendor_replies.append([3, frame[1], copy.deepcopy(answer)])

    # Read replies independently from server commands, so local control and lifecycle RPCs cannot deadlock the peer.
    async def read_charger(self, charger: Any) -> None:
        async for raw in charger:
            frame = decode(raw)
            if frame[0] != 2:
                self.replies[frame[1]].set_result(frame)
                continue
            action, payload = frame[2:]
            self.device_calls.append(copy.deepcopy(frame))
            answer = self.firmware.answer(action, payload)
            if action == "GetCompositeSchedule":
                await asyncio.sleep(self.composite_reply_delay)
            if action == "SetChargingProfile":
                self.received_profiles.append(payload["csChargingProfiles"]["chargingProfileId"])
                self.received_limits.append(
                    payload["csChargingProfiles"]["chargingSchedule"]["chargingSchedulePeriod"][0]["limit"]
                )
            elif action == "RemoteStopTransaction":
                self.stop_target = payload["transactionId"]
                self.remote_stop.set()
            if self.before_reply is not None:
                await self.before_reply(action, payload)
            await charger.send(build_call_result(frame[1], answer))
            if (
                action == "TriggerMessage"
                and payload.get("requestedMessage") == "BootNotification"
                and self.boot_on_probe
            ):
                self.auto_boots += 1
                token = "device-boot-" + str(self.auto_boots)
                self.replies[token] = asyncio.get_running_loop().create_future()
                await charger.send(build_call(token, "BootNotification", BOOT))

    # Submit an actual device CALL while the separate reader continues answering proxy RPCs.
    async def call(self, charger: Any, token: str, action: str, payload: dict[str, Any]) -> list[Any]:
        future: asyncio.Future[list[Any]] = asyncio.get_running_loop().create_future()
        self.replies[token] = future
        await charger.send(build_call(token, action, payload))
        # Trial Boot writes to the journal before its five-second send budget starts.
        # Allow time for that write and loopback delivery on a busy test runner.
        reply_timeout = 8 if action == "BootNotification" else 2
        answer = await asyncio.wait_for(future, reply_timeout)
        if answer[0] == 3 and action == "StartTransaction":
            if self.firmware.active != answer[2]["transactionId"]:
                self.remote_stop.clear()
                self.stop_target = None
            self.firmware.active = answer[2]["transactionId"]
            if not any(row["transactionId"] == self.firmware.active for row in self.history):
                self.history.append({"transactionId": self.firmware.active, "start": copy.deepcopy(payload)})
        elif answer[0] == 3 and action == "StopTransaction":
            # A delayed report can follow native closure. It must never clear a newer active session.
            local = payload["transactionId"]
            for row in self.history:
                if row["transactionId"] == local and "stop" not in row:
                    row["stop"] = copy.deepcopy(payload)
                    if self.firmware.active in (None, local):
                        self.firmware.active = None
                        self.firmware.requested_current = 0
                        if self.cp == "C":
                            self.cp, self.connection = "B", "Plug"
        return answer

    # A new authenticated charger socket represents the same independent physical device after proxy restart.
    def connection_to(self, session: TrialSession) -> Any:
        config = session.prepared.config
        return connect(
            f"wss://127.0.0.1:{config.listener_port}" + config.charger_path,
            ssl=session.prepared.tls.client,
            additional_headers=[]
            if session.prepared.tls.incoming is None
            else [("Authorization", session.prepared.tls.incoming)],
            subprotocols=["ocpp1.6"],
            logger=TRANSPORT_LOG,
            proxy=None,
        )
