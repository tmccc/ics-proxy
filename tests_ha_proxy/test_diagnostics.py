"""The real HA diagnostic surfaces explain cached evidence without reading the charger or exposing private data."""

import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests_ha_proxy.test_client import TOKEN, setup
from tests_ha_proxy.test_client import peer as peer

PRIVATE = "SYNTHETIC_PRIVATE_DIAGNOSTIC_VALUE"


# Include useful bounded evidence and deliberate private extras at every nested projection boundary.
def detail():
    return {
        "schema_version": 1,
        "available": True,
        "sampled_at": 10000,
        "original_fault": None,
        "recovery": "not_assessed",
        "blockers": [],
        "pending_commands": [
            {
                "action": "pause",
                "state": "uncertain",
                "accepted_at": None,
                "age_seconds": None,
                "confirmation": "unknown",
                "result": {"private": PRIVATE},
                "id": PRIVATE,
            }
        ],
        "pending_command_count": 1,
        "commands_truncated": False,
        "workers": {"start": "cancelled", "current": "absent", "owned_io_pending": True, "private": PRIVATE},
        "protocol": {
            "cloud": {
                "rpc": {"action": "StopTransaction", "phase": "awaiting_reply", "private": PRIVATE},
                "fault": {"count": 1, "received_close_code": 1008, "detail": PRIVATE},
            }
        },
        "timeline": [
            {
                "state": "attention",
                "phase": "blocked",
                "at_epoch": 10000,
                "blockers": ["command_outcome_unknown", PRIVATE],
                "private": PRIVATE,
            }
        ],
        "timeline_scope": "current_process",
        "private": PRIVATE,
    }


# Intent: local Start approval explanations remain separate from health and never render arbitrary peer text.
# Why: an expired approval used to leave Start unavailable without telling the owner how the online path differs.
@pytest.mark.parametrize(
    "authorization,expected",
    [
        ("renewal_required", "request fresh approval"),
        ("expired_cloud_unavailable", "needs fresh approval"),
        ("denied", "has not approved"),
        ("no_approved_tag", "No local Start tag"),
    ],
)
async def test_start_authorization_explanation_is_allowlisted(actual_hass, authorization, expected):
    from custom_components.ics_proxy.diagnostic_view import explanation

    data = {
        "healthy": True,
        "diagnostics": detail() | {"pending_commands": [], "pending_command_count": 0},
        "start_authorization": authorization,
    }
    assert expected in explanation(data, fresh=True, native_fresh=True)
    data["start_authorization"] = PRIVATE
    assert PRIVATE not in explanation(data, fresh=True, native_fresh=True)
    data["start_authorization"] = authorization
    assert "stale" in explanation(data, fresh=False, native_fresh=True)
    assert "reading is stale" in explanation(data, fresh=True, native_fresh=False)
    if authorization == "expired_cloud_unavailable":
        data["health_blockers"] = ["cloud_disconnected"]
        assert expected in explanation(data, fresh=True, native_fresh=True)


# Intent: the real HA control-mode entity explains an expired approval without making the service unhealthy.
# Why: a core-only status field would still leave the owner-facing diagnostic surface silent.
async def test_actual_control_mode_sensor_explains_start_renewal(actual_hass, peer):
    peer["state"]["diagnostics"] = detail() | {"pending_commands": [], "pending_command_count": 0}
    peer["state"]["start_authorization"] = "renewal_required"
    entry = await setup(actual_hass, peer)
    entity = actual_hass.states.get("sensor.ics_proxy_control_mode")
    assert entity is not None
    assert "request fresh approval" in entity.attributes["diagnostic_summary"]
    assert entry.runtime_data.data["healthy"] is True


# Intent: an automatic outage Pause can also explain why the overnight fallback cannot Start.
# Why: the same host-clock reading says nothing about other controls or whether the window was missed.
async def test_actual_control_mode_sensor_explains_overnight_start_clock_block(actual_hass, peer):
    state = peer["state"]
    state.update(
        healthy=False,
        local_healthy=True,
        state="local_only",
        cloud_connected=False,
        desired_control="paused",
        control_mode="paused",
        local_hold_verified=True,
        owner_control_enabled=False,
        station_ceiling_a=0,
        pause_reason="cloud_connection_failed",
        health_blockers=["cloud_disconnected"],
        diagnostics=detail() | {"pending_commands": [], "pending_command_count": 0},
        overnight_start_blocker="clock_unsynchronized",
    )
    entry = await setup(actual_hass, peer)
    entity_id = "sensor.ics_proxy_control_mode"
    entity = actual_hass.states.get(entity_id)
    assert entity.state == "Paused locally"
    assert "host clock is unsynchronized" in entity.attributes["overnight_start_blocker"]
    assert "cloud connection is unavailable" in entity.attributes["diagnostic_summary"]
    assert actual_hass.states.get("button.ics_proxy_start").state != "unavailable"

    state.update(overnight_start_blocker="clock_check_unavailable", native_age_seconds=None)
    await entry.runtime_data.async_refresh()
    entity = actual_hass.states.get(entity_id)
    assert "could not check host clock synchronization" in entity.attributes["overnight_start_blocker"]

    state["status_age_seconds"] = 16
    await entry.runtime_data.async_refresh()
    assert "overnight_start_blocker" not in actual_hass.states.get(entity_id).attributes

    state["status_age_seconds"] = 0
    for invalid in (PRIVATE, [PRIVATE]):
        state["overnight_start_blocker"] = invalid
        await entry.runtime_data.async_refresh()
        assert "overnight_start_blocker" not in actual_hass.states.get(entity_id).attributes

    del state["overnight_start_blocker"]
    await entry.runtime_data.async_refresh()
    assert "overnight_start_blocker" not in actual_hass.states.get(entity_id).attributes
    assert set(peer["commands"]) == {"status"}


# Intent: fresh status explains a specific wait even when no native sample is safe for the dashboard.
# Why: the charger can report a valid interim state before both sides of session closure agree.
async def test_actual_control_mode_explains_exact_owner_closure(actual_hass, peer):
    peer["state"].update(
        state="reconciling",
        healthy=False,
        control_mode="waiting",
        native_age_seconds=None,
        health_blockers=["native_stale", "control_verification_pending"],
        diagnostics=detail()
        | {
            "blockers": ["owner_session_closure_pending"],
            "pending_commands": [],
            "pending_command_count": 0,
        },
    )
    entry = await setup(actual_hass, peer)
    entity_id = "sensor.ics_proxy_control_mode"
    assert "confirm the local session is closed" in actual_hass.states.get(entity_id).attributes["diagnostic_summary"]
    peer["state"]["status_age_seconds"] = 16
    await entry.runtime_data.async_refresh()
    assert "status is unavailable or stale" in actual_hass.states.get(entity_id).attributes["diagnostic_summary"]


# Intent: explain the verified identity of the blocked session without turning the saved hold into a native reading.
# Why: the local display needs the session ID while stale status and support downloads must omit it.
async def test_actual_control_mode_identifies_previous_session_awaiting_closure(actual_hass, peer):
    from custom_components.ics_proxy.diagnostics import async_get_config_entry_diagnostics

    peer["state"].update(
        state="reconciling",
        healthy=False,
        desired_control="app",
        control_mode="waiting",
        native_age_seconds=None,
        diagnostics=detail()
        | {
            "blockers": ["ordinary_session_closure_pending"],
            "closure_session_id": 456789,
            "pending_commands": [],
            "pending_command_count": 0,
        },
    )
    entry = await setup(actual_hass, peer)
    entity_id = "sensor.ics_proxy_control_mode"
    entity = actual_hass.states.get(entity_id)
    assert entity.state == "Verifying previous session closure"
    assert "session 456789 closed after unplugging" in entity.attributes["diagnostic_summary"]
    support = await async_get_config_entry_diagnostics(actual_hass, entry)
    assert "previous session closed after unplugging" in support["summary"]
    assert "456789" not in json.dumps(support)

    for value in (PRIVATE, True, 2**31):
        peer["state"]["diagnostics"]["closure_session_id"] = value
        await entry.runtime_data.async_refresh()
        assert (
            "previous session closed after unplugging"
            in actual_hass.states.get(entity_id).attributes["diagnostic_summary"]
        )

    peer["state"]["status_age_seconds"] = 16
    await entry.runtime_data.async_refresh()
    entity = actual_hass.states.get(entity_id)
    assert entity.state in ("Waiting for verification", "unavailable")
    assert "status is unavailable or stale" in entity.attributes["diagnostic_summary"]


# Intent: distinguish the available Stop outcomes, including when iCS is offline.
# Why: a charger reply can be known before closure, and private wire IDs are irrelevant to the operator.
async def test_actual_control_mode_explains_previous_session_stop_outcome(actual_hass, peer):
    from custom_components.ics_proxy.diagnostics import async_get_config_entry_diagnostics

    values = detail() | {
        "blockers": ["ordinary_session_closure_pending", "cloud_disconnected"],
        "closure_session_id": 456789,
        "pending_commands": [],
        "pending_command_count": 0,
    }
    peer["state"].update(
        state="waiting_for_cloud",
        healthy=False,
        cloud_connected=False,
        desired_control="app",
        control_mode="waiting",
        native_age_seconds=None,
        diagnostics=values,
    )
    entry = await setup(actual_hass, peer)
    entity_id = "sensor.ics_proxy_control_mode"
    for outcome, message in (
        ("accepted", "charger accepted Stop for session 456789"),
        ("rejected", "charger rejected Stop for session 456789"),
        ("unconfirmed", "Stop outcome for session 456789 is unconfirmed"),
        ("joined", "following an earlier Stop for session 456789"),
    ):
        peer["state"]["diagnostics"]["closure_stop_outcome"] = outcome
        await entry.runtime_data.async_refresh()
        entity = actual_hass.states.get(entity_id)
        attributes = entity.attributes
        assert entity.state == "Verifying previous session closure"
        assert message in attributes["diagnostic_summary"]
        assert "manufacturer cloud connection is unavailable" in attributes["diagnostic_summary"]
        assert attributes["diagnostic_details"]["closure_stop_outcome"] == outcome
        support = await async_get_config_entry_diagnostics(actual_hass, entry)
        assert "456789" not in json.dumps(support)

    peer["state"]["diagnostics"]["closure_stop_outcome"] = PRIVATE
    await entry.runtime_data.async_refresh()
    entity = actual_hass.states.get(entity_id)
    assert PRIVATE not in json.dumps(dict(entity.attributes))
    assert "session 456789 closed after unplugging" in entity.attributes["diagnostic_summary"]

    peer["state"]["diagnostics"]["closure_delivery_pending"] = True
    await entry.runtime_data.async_refresh()
    assert actual_hass.states.get(entity_id).state == "Verifying previous session closure"
    for cloud_online in (True, False):
        blockers = ["lifecycle_acknowledgement_pending"]
        if not cloud_online:
            blockers.append("cloud_disconnected")
        peer["state"].update(state="reconciling" if cloud_online else "waiting_for_cloud", cloud_connected=cloud_online)
        peer["state"]["diagnostics"].update(blockers=blockers)
        await entry.runtime_data.async_refresh()
        entity = actual_hass.states.get(entity_id)
        attributes = entity.attributes
        assert entity.state == "Awaiting iCS acknowledgement"
        assert "session 456789 is closed and output is 0 A" in attributes["diagnostic_summary"]
        assert "Waiting for iCS to acknowledge the Stop report" in attributes["diagnostic_summary"]
        assert ("manufacturer cloud connection is unavailable" in attributes["diagnostic_summary"]) is not cloud_online
        assert attributes["diagnostic_details"]["closure_delivery_pending"] is True
        support = await async_get_config_entry_diagnostics(actual_hass, entry)
        assert "456789" not in json.dumps(support)


# Intent: an unconfirmed Return has ended, while an accepted Return is still in progress.
# Why: the owner needs to know whether to wait or press Return again.
async def test_actual_control_mode_explains_unconfirmed_return(actual_hass, peer):
    value = detail()
    value["pending_commands"][0]["action"] = "app_control"
    state = peer["state"]
    state.update(
        diagnostics=value,
        desired_control="paused",
        local_hold_verified=True,
        can_return=True,
        start_authorization="renewal_required",
    )
    entry = await setup(actual_hass, peer)
    entity_id = "sensor.ics_proxy_control_mode"
    assert "Press Return again" in actual_hass.states.get(entity_id).attributes["diagnostic_summary"]

    state["can_return"] = False
    await entry.runtime_data.async_refresh()
    assert actual_hass.states.get(entity_id).attributes["diagnostic_summary"] == (
        "The previous Return ended without confirmation."
    )
    value["pending_commands"][0].update(state="accepted", confirmation="pending")
    await entry.runtime_data.async_refresh()
    assert "still awaiting" in actual_hass.states.get(entity_id).attributes["diagnostic_summary"]


# Intent: English explanations distinguish unknown/strict outcomes, storage waits, measurement faults and Pause.
# Why: a fault label must not suggest ordinary Pause/Return can waive an interrupted or strict recovery audit.
@pytest.mark.parametrize(
    "recovery,blocker,fault,expected",
    [
        ("strict_refusal", None, None, "operator review is required"),
        ("audit_outcome_unknown", None, None, "ordinary recovery remains blocked"),
        ("verification_pending", "delivery_storage_pending", None, "required journal storage"),
        (
            "not_assessed",
            "vendor_reply_storage_pending",
            None,
            "The charger answered, and the proxy is saving the reply.",
        ),
        ("not_assessed", "pause_verification_pending", None, "physical zero output has not yet been verified"),
        ("not_assessed", "command_outcome_unknown", None, "unresolved outcome"),
        ("not_assessed", "status_unavailable", None, "could not read all of its current status"),
        ("not_assessed", "cloud_start_pending", None, "cloud Start is awaiting its matching session"),
        ("verification_pending", "fault_latched", "measured_output_limit_exceeded", "validated measurements exceeded"),
    ],
)
async def test_diagnostic_explanations_keep_evidence_categories_distinct(
    actual_hass, recovery, blocker, fault, expected
):
    from custom_components.ics_proxy.diagnostic_view import diagnostics, explanation

    value = detail() | {
        "recovery": recovery,
        "blockers": [blocker] if blocker else [],
        "original_fault": {"code": fault, "first_at": 9990} if fault else None,
    }
    data = {"healthy": False, "diagnostics": value}
    before = copy.deepcopy(data)
    assert expected in explanation(data, fresh=True, native_fresh=True)
    assert PRIVATE not in json.dumps(diagnostics(value, timeline=True))
    assert data == before


# Intent: a known charger check awaiting storage has its own explanation.
# Why: an interrupted audit and a received result awaiting a local write have different evidence.
async def test_native_repair_publication_wait_has_a_distinct_explanation(actual_hass):
    from custom_components.ics_proxy.diagnostic_view import explanation

    value = detail() | {
        "current_fault": "native_repair_publication_pending",
        "recovery": "audit_outcome_unknown",
    }
    assert "saving the result" in explanation({"diagnostics": value}, fresh=True, native_fresh=True)


# Intent: a known charging reply remains visible while the actual outcome is still pending.
# Why: a reply to Stop is not evidence that the charger has closed the session.
async def test_pending_charger_reply_does_not_explain_a_completed_command(actual_hass):
    from custom_components.ics_proxy.diagnostic_view import diagnostics, explanation

    value = detail()
    value["pending_commands"][0].update(confirmation="reply_received")
    data = {"healthy": False, "diagnostics": value}
    assert diagnostics(value)["pending_commands"][0]["confirmation"] == "reply_received"
    assert "still checking the outcome" in explanation(data, fresh=True, native_fresh=True)


# Intent: unsupported or malformed optional diagnostic fields do not leak arbitrary data or create positive authority.
# Why: a compatible older proxy remains usable, and diagnostic parsing must handle real bounded JSON edge shapes.
@pytest.mark.parametrize(
    "value", [None, [], {"schema_version": True}, {"schema_version": 2}, {"schema_version": 1, "available": False}]
)
async def test_unsupported_diagnostic_details_are_honestly_unavailable(actual_hass, value):
    from custom_components.ics_proxy.diagnostic_view import diagnostics, explanation

    assert diagnostics(value)["available"] is False
    assert "unavailable" in explanation({"diagnostics": value, "healthy": True}, fresh=True, native_fresh=True)


# Intent: surface the primary fault in both the HA entity and notice when optional diagnostics are unavailable.
# Why: an operator still needs the available reason for the proxy's attention state.
async def test_primary_fault_explains_problem_without_optional_details(actual_hass, peer):
    peer["state"].update(
        healthy=False,
        state="attention",
        fault="measured_output_limit_exceeded",
        diagnostics={"schema_version": 1, "available": False},
    )
    entry = await setup(actual_hass, peer)
    coordinator = entry.runtime_data
    entity = actual_hass.states.get("sensor.ics_proxy_control_mode")
    assert "validated measurements exceeded" in entity.attributes["diagnostic_summary"]
    coordinator.problem_since -= 61
    coordinator.update_notification(False)
    await actual_hass.async_block_till_done()
    assert coordinator.notified
    assert "validated measurements exceeded" in coordinator.notice.detail


# Intent: hostile nested strings, nonfinite numbers and oversized lists cannot bypass reconstruction or size bounds.
# Why: support downloads must be useful even when optional peer data is malformed and must remain safe to share.
async def test_diagnostic_allowlist_reconstructs_nested_data_and_bounds_arrays(actual_hass):
    from custom_components.ics_proxy.diagnostic_view import diagnostics

    value = detail()
    legacy = diagnostics(value, timeline=True)
    assert legacy["reporting_dropped_events"] is None and legacy["timeline"][0]["sequence"] is None
    for bad in (PRIVATE, True, 0.5, -1, 10**1000):
        value["reporting_dropped_events"] = value["timeline"][0]["sequence"] = bad
        result = diagnostics(value, timeline=True)
        assert result["reporting_dropped_events"] is None and result["timeline"][0]["sequence"] is None
    value["reporting_dropped_events"] = 5
    value["timeline"][0]["sequence"] = 6
    value.update(timeline=value["timeline"] * 100)
    result = diagnostics(value, timeline=True)
    assert result["reporting_dropped_events"] == 5 and result["timeline"][0]["sequence"] == 6
    assert len(result["timeline"]) == 20 and PRIVATE not in json.dumps(result)
    result["timeline"][0]["blockers"].clear()
    assert value["timeline"][0]["blockers"] == ["command_outcome_unknown", PRIVATE]
    for change in (
        {"sampled_at": 10**1000},
        {"sampled_at": float("nan")},
        {"original_fault": {"code": PRIVATE}},
        {"recovery": PRIVATE},
        {"blockers": [PRIVATE, {}, [PRIVATE]]},
        {"pending_commands": [{"action": PRIVATE}]},
    ):
        assert diagnostics(value | change)["available"] is False


# Intent: unsupported faults and contradictory pending summaries cannot produce a reassuring healthy explanation.
# Why: dropping unrecognized evidence must not conceal an unresolved operation behind otherwise green base health.
@pytest.mark.parametrize(
    "change",
    [
        {"current_fault": PRIVATE},
        {"pending_command_count": 0},
        {"pending_command_count": 1.5},
        {"pending_commands": [{"action": "pause", "state": "uncertain"}]},
        {"commands_truncated": True},
    ],
)
async def test_inconsistent_optional_evidence_never_becomes_no_problem(actual_hass, change):
    from custom_components.ics_proxy.diagnostic_view import diagnostics, explanation

    value = detail() | change
    assert diagnostics(value)["available"] is False
    summary = explanation({"diagnostics": value, "healthy": True}, fresh=True, native_fresh=True)
    assert "unavailable" in summary and "No problem" not in summary


# Intent: real HA exports cached redacted evidence and public versions without another status or mutation request.
# Why: collecting support information must neither repeat a lost control command nor change the live snapshot.
@pytest.mark.parametrize("stale,failed", [(False, False), (True, False), (False, True)])
async def test_real_ha_diagnostic_download_is_passive_redacted_and_truthful(
    actual_hass, peer, monkeypatch, stale, failed
):
    peer["state"]["diagnostics"] = detail()
    peer["state"]["private"] = PRIVATE
    peer["state"]["software"] = {"proxy_python": "3.14.4", "proxy_source_sha256": "c" * 64, "token": TOKEN}
    entry = await setup(actual_hass, peer)
    from homeassistant.loader import async_get_integration

    from custom_components.ics_proxy.diagnostics import async_get_config_entry_diagnostics

    integration = await async_get_integration(actual_hass, "ics_proxy")
    coordinator = entry.runtime_data
    if stale:
        coordinator.received_at -= 30
    if failed:
        coordinator.last_update_success = False
    before = copy.deepcopy(coordinator.data), list(peer["requests"])

    # Export is forbidden from refreshing or querying the management peer, even for a supposedly harmless receipt.
    async def deny(*args, **kwargs):
        raise AssertionError("diagnostic download attempted networking")

    monkeypatch.setattr(coordinator.client, "request", deny)
    report = await async_get_config_entry_diagnostics(actual_hass, entry)
    assert report["snapshot_fresh"] is (not stale and not failed)
    assert report["software"]["client_version"] == str(integration.version)
    assert len(report["software"]["client_source_sha256"]) == 64
    assert report["software"]["installed_client"]["source_sha256"] == report["software"]["client_source_sha256"]
    assert report["software"]["proxy_source_sha256"] == "c" * 64
    assert report["diagnostics"]["pending_commands"][0]["confirmation"] == "unknown"
    if stale or failed:
        assert all(value is None for value in report["measurements"].values())
        assert "last known" in report["summary"]
    else:
        assert report["measurements"]["power_w"] == 0
    assert PRIVATE not in json.dumps(report) and TOKEN not in json.dumps(report)
    assert (coordinator.data, peer["requests"]) == before
    report["diagnostics"]["timeline"][0]["blockers"].clear()
    assert coordinator.data == before[0]


# Intent: setup records the original client build before a file-only deployment, even if diagnostics first runs later.
# Why: an entry reload keeps the already imported Python modules in the same Home Assistant process.
async def test_diagnostics_distinguishes_current_process_from_replacement_files(
    actual_hass, peer, tmp_path, monkeypatch
):
    from custom_components.ics_proxy import diagnostics

    installed, staged = tmp_path / "installed", tmp_path / "staged"
    for root, version, build in ((installed, "1.2.3", "a" * 12), (staged, "1.2.4", "b" * 12)):
        root.mkdir()
        (root / "manifest.json").write_text(json.dumps({"version": version}))
        (root / "BUILD").write_text(build)
        (root / "__init__.py").write_text(f"# {build}\n")
    monkeypatch.setattr(diagnostics, "__file__", str(installed / "diagnostics.py"))
    original = diagnostics.client_build_info()
    entry = await setup(actual_hass, peer)
    installed.rename(tmp_path / "previous")
    staged.rename(installed)
    assert await actual_hass.config_entries.async_reload(entry.entry_id)

    software = (await diagnostics.async_get_config_entry_diagnostics(actual_hass, entry))["software"]
    assert software["client_version"] == original["version"] == "1.2.3"
    assert software["client_build"] == original["build"] == "a" * 12
    assert software["client_source_sha256"] == original["source_sha256"]
    assert software["installed_client"] == diagnostics.client_build_info()
    assert software["installed_client"]["version"] == "1.2.4"
    assert software["installed_client"]["build"] == "b" * 12
    assert software["installed_client"]["source_sha256"] != original["source_sha256"]


# Intent: failed first setup produces a bounded missing-snapshot download without needing runtime_data or a token.
# Why: an unavailable integration is precisely when collecting diagnostics is most useful.
async def test_diagnostic_download_handles_failed_first_setup(actual_hass):
    from custom_components.ics_proxy.diagnostics import async_get_config_entry_diagnostics

    report = await async_get_config_entry_diagnostics(actual_hass, SimpleNamespace(data={"token": PRIVATE}))
    assert report["snapshot_available"] is False and report["snapshot_fresh"] is False
    software = report["software"]
    assert software["client_version"] is software["client_build"] is software["client_source_sha256"] is None
    assert software["installed_client"]["version"] is not None
    assert PRIVATE not in json.dumps(report) and "last known" in report["summary"]


# Intent: dashboard and delayed notice use safe explanations while existing mode IDs and control gating stay intact.
# Why: a better fault report must not imply that unknown output is zero or restart a debounce deadline.
async def test_diagnostic_explanation_reaches_real_entities_and_notice(actual_hass, peer, monkeypatch):
    peer["state"].update(healthy=False, state="attention", diagnostics=detail())
    peer["state"]["diagnostics"].update(recovery="audit_outcome_unknown", blockers=["native_audit_outcome_unknown"])
    entry = await setup(actual_hass, peer)
    coordinator = entry.runtime_data
    state = actual_hass.states.get("sensor.ics_proxy_control_mode")
    assert state.state == "Needs attention"
    assert "ordinary recovery remains blocked" in state.attributes["diagnostic_summary"]
    assert "timeline" not in state.attributes["diagnostic_details"]
    coordinator.problem_since -= 61
    coordinator.update_notification(False)
    await actual_hass.async_block_till_done()
    from tests_ha_proxy.test_freshness_recovery import _async_get_or_create_notifications

    notice = _async_get_or_create_notifications(actual_hass)[coordinator.notification_id]
    assert coordinator.notified and "ordinary recovery remains blocked" in coordinator.notice.detail
    assert "ordinary recovery remains blocked" in str(notice)
    assert PRIVATE not in json.dumps(dict(state.attributes)) and PRIVATE not in str(notice)
    from homeassistant.components import persistent_notification

    created = []
    original = persistent_notification.async_create

    # Observe actual notice updates while retaining HA's real persistence and the same notification identifier.
    def record(*args, **kwargs):
        created.append(kwargs["notification_id"])
        return original(*args, **kwargs)

    monkeypatch.setattr(persistent_notification, "async_create", record)
    since = coordinator.problem_since
    peer["state"]["diagnostics"].update(recovery="strict_refusal", blockers=["strict_native_refusal"])
    await coordinator.async_refresh()
    await actual_hass.async_block_till_done()
    notice = _async_get_or_create_notifications(actual_hass)[coordinator.notification_id]
    assert "operator review is required" in str(notice)
    assert coordinator.problem_since == since and created == [coordinator.notification_id]
    await coordinator.async_refresh()
    assert created == [coordinator.notification_id]
    assert set(peer["commands"]) == {"status"}


# Intent: an installed release candidate displays its public client version in diagnostics.
# Why: the project publishes release candidates with a hyphen in the manifest version.
def test_client_diagnostics_keeps_the_release_candidate_version(tmp_path, monkeypatch):
    from custom_components.ics_proxy import diagnostics

    monkeypatch.setattr(diagnostics, "__file__", str(tmp_path / "diagnostics.py"))
    (tmp_path / "manifest.json").write_text('{"version": "1.8.0-rc2"}')
    assert diagnostics.client_build_info() == {"version": "1.8.0-rc2", "build": None, "source_sha256": None}


# Intent: withhold client build details when an installed file changes during inspection.
# Why: the deployment directory can stay intact while individual files come from different builds.
def test_client_diagnostics_refuses_build_changed_during_read(tmp_path, monkeypatch):
    from custom_components.ics_proxy import diagnostics

    monkeypatch.setattr(diagnostics, "__file__", str(tmp_path / "diagnostics.py"))
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"version": "1.8.0-rc2"}')
    (tmp_path / "entry.py").write_text("BUILD = 'original'\n")
    read = Path.read_bytes

    # Replace the manifest contents in place while the source hash is being read.
    def install_during_read(path):
        data = read(path)
        if path.name == "entry.py":
            manifest.write_text('{"version": "1.8.0-rc3"}')
        return data

    with monkeypatch.context() as installation:
        installation.setattr(Path, "read_bytes", install_during_read)
        assert diagnostics.client_build_info() == {"version": None, "build": None, "source_sha256": None}
    assert diagnostics.client_build_info()["version"] == "1.8.0-rc3"
