"""The release gate: which checks a release needs and how their results are judged."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from tests.tool_loader import load_tool

gate = load_tool("release_gate")


# Intent: build a minimal check-run record the way the GitHub API returns it.
# Why: the gate reads only name, status and conclusion.
def _run(name: str, status: str = "completed", conclusion: str | None = "success") -> dict[str, object]:
    return {"name": name, "status": status, "conclusion": conclusion}


# Intent: the hosted gate follows the actual aggregate job whose prerequisites cover both matrices.
# Why: the aggregate job is the result that combines static, engine, and Home Assistant checks.
def test_gate_uses_the_workflows_aggregate_check() -> None:
    workflow = Path(__file__).resolve().parents[1] / ".github/workflows/checks.yml"
    config = yaml.safe_load(workflow.read_text())
    assert config["run-name"] == "Checks ${{ github.ref }}"
    jobs = config["jobs"]
    assert set(jobs["checks"]["needs"]) == {"static", "engine", "ha-layer"}
    assert gate.REQUIRED_CHECKS == (jobs["checks"].get("name", "checks"),)


# Intent: a missing or unfinished required check waits, a finished failure fails at once, all green passes.
# Why: a missing aggregate check might still run; a completed failure must not pass.
def test_evaluate_waits_fails_or_passes() -> None:
    assert gate.evaluate([_run("checks")]) == ("pass", "all required checks succeeded")
    assert gate.evaluate([_run("validate"), _run("validate-hacs")])[0] == "pending"
    assert gate.evaluate([_run("checks", status="in_progress", conclusion=None)])[0] == "pending"
    assert gate.evaluate([_run("checks", conclusion="failure")])[0] == "fail"


# Intent: the hosted checker polls the exact commit and ignores other providers and other commits.
# Why: a pull-request check can exercise a synthetic merge rather than the commit chosen for release.
def test_check_run_fetch_is_bound_to_workflow_push_and_full_commit(monkeypatch) -> None:
    sha = "a" * 40
    right = {
        **_run("Checks"),
        "head_sha": sha,
        "event": "push",
        "id": 8,
        "head_branch": "main",
        "display_title": "Checks refs/heads/main",
    }
    other_commit = {**right, "head_sha": "b" * 40, "id": 9}
    pull_request = {**right, "event": "pull_request", "id": 10}

    # Verify the query and its time budget, then return both eligible and unrelated results.
    def fetch(command, **kwargs):
        assert command[:3] == [
            "gh",
            "api",
            f"repos/example/ics-proxy/actions/workflows/checks.yml/runs?event=push&head_sha={sha}",
        ]
        assert 0 < kwargs["timeout"] <= 5
        return SimpleNamespace(stdout="\n".join(json.dumps(row) for row in [other_commit, pull_request, right]))

    monkeypatch.setattr(gate.subprocess, "run", fetch)
    assert gate._fetch_push_runs("example/ics-proxy", sha, timeout=5) == [{**right, "name": "checks"}]
    assert gate.main(["example/ics-proxy", sha, "--timeout", "5"]) == 0
    with pytest.raises(SystemExit) as error:
        gate.main(["example/ics-proxy", "main"])
    assert error.value.code == 2


# Intent: refuse a successful hosted response that arrives after the deadline.
# Why: a late result cannot establish that the release passed within the caller's requested wait.
def test_gate_does_not_accept_a_late_result() -> None:
    now = 10.0

    # Advance past the deadline before returning a successful check.
    def fetch(remaining):
        nonlocal now
        assert remaining == 1
        now += 2
        return [_run("checks")]

    assert gate.wait_for_gate(fetch, 1, clock=lambda: now) == (False, "timeout: waiting for checks")


# Intent: cap both polling sleep and each request budget at the remaining time.
# Why: a scheduled poll after the deadline can delay or incorrectly approve a release.
def test_gate_sleeps_only_until_the_deadline() -> None:
    now, budgets, sleeps = 10.0, [], []

    # Leave the check pending and record the time budget for each poll.
    def fetch(remaining):
        budgets.append(remaining)
        return []

    # Advance the deterministic clock by the requested polling interval.
    def sleep(seconds):
        nonlocal now
        sleeps.append(seconds)
        now += seconds

    assert gate.wait_for_gate(fetch, 5, interval=3, sleep=sleep, clock=lambda: now) == (
        False,
        "timeout: waiting for checks",
    )
    assert budgets == [5, 2] and sleeps == [3, 2]


# Intent: report an expired hosted subprocess through the release CLI's normal failure output.
# Why: a hung request should terminate the polling attempt at its deadline.
def test_gate_reports_subprocess_timeout(monkeypatch, capsys) -> None:
    # Model the subprocess reaching its remaining time budget.
    def fetch(command, *, timeout, **kwargs):
        assert 0 < timeout <= 1
        raise gate.subprocess.TimeoutExpired(command, timeout)

    monkeypatch.setattr(gate.subprocess, "run", fetch)
    assert gate.main(["example/ics-proxy", "a" * 40, "--timeout", "1"]) == 1
    assert capsys.readouterr().err == "RELEASE GATE FAILED: timeout: waiting for checks\n"


# Intent: when a check ran twice on a commit, the newest run decides, whatever order the API lists them in.
# Why: an older successful run cannot grant approval while a newer rerun is pending or has failed.
def test_the_newest_run_of_a_check_decides() -> None:
    skipped = {**_run("checks", conclusion="skipped"), "id": 1}
    passed = {**_run("checks"), "id": 2}
    pending = {**_run("checks", status="queued", conclusion=None), "id": 3}
    assert gate.evaluate([passed, skipped])[0] == "pass"
    assert gate.evaluate([pending, passed, skipped])[0] == "pending"
    assert gate.evaluate([{**skipped, "id": 4}, passed])[0] == "fail"


# Intent: Check the main and tag push independently in both run orders.
# Why: One successful ref must never mask the other ref's failure.
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("outcome", ["failure", "cancelled", "pending", "missing", "success"])
def test_main_and_tag_have_independent_results(monkeypatch, reverse, outcome):
    sha, tag = "a" * 40, "v0.3.0-rc13"
    main = dict(
        _run("checks"), head_sha=sha, event="push", head_branch="main", id=101, display_title="Checks refs/heads/main"
    )
    release = dict(main, head_branch=tag, display_title=f"Checks refs/tags/{tag}", id=100)
    branch = dict(release, id=102, display_title=f"Checks refs/heads/{tag}")
    rows = [main, branch, dict(release, head_sha="b" * 40), dict(release, event="pull_request")]
    if outcome != "missing":
        rows.append(dict(release, status="queued" if outcome == "pending" else "completed", conclusion=outcome))
    if reverse:
        rows.reverse()
    monkeypatch.setattr(
        gate.subprocess, "run", lambda *a, **kw: SimpleNamespace(stdout="\n".join(map(json.dumps, rows)))
    )
    runs = gate._fetch_push_runs("example/ics-proxy", sha, timeout=1, tag=tag)
    assert {r["id"] for r in runs} == ({101} if outcome == "missing" else {100, 101})
    expected = {"success": "pass", "missing": "pending", "pending": "pending"}.get(outcome, "fail")
    assert gate.evaluate(runs, ("checks", f"checks on {tag}"))[0] == expected
    if expected != "pending":
        assert gate.main(["example/ics-proxy", sha, "--tag", tag]) == (0 if expected == "pass" else 1)


# Intent: Select the latest attempt within each exact ref.
# Why: An earlier pass cannot qualify a newer failure.
def test_latest_attempt_is_scoped_to_its_ref():
    tag = dict(_run("checks", conclusion="failure"), id=100, head_branch="v0.3.0-rc13", run_attempt=1)
    main = dict(_run("checks"), id=101, head_branch="main")
    rerun = dict(tag, run_attempt=2, conclusion="success")
    assert gate.evaluate([main, tag])[0] == "fail"
    assert gate.evaluate([rerun, main, tag])[0] == "pass"
    assert gate.evaluate([rerun, dict(main, conclusion="failure"), tag])[0] == "fail"
    assert gate.evaluate([dict(rerun, status="in_progress"), main, tag])[0] == "pending"
