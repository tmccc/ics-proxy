#!/usr/bin/env python3
"""Check the hosted result for an exact release commit.

The ``checks`` job in ``.github/workflows/checks.yml`` succeeds only once static,
routine engine and both Home Assistant legs pass. Live deployment requires the
complete source-bound qualification audit used by ``tools/validate.py``::

    python tools/release_gate.py <owner/repo> <sha> [--tag vX.Y.Z] [--timeout 900]

Use a full commit SHA and an authenticated ``gh`` session with access to the repository.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence

REQUIRED_CHECKS: tuple[str, ...] = ("checks",)


# Reduce the check runs of one commit to pass, fail or pending for the required checks.
# A missing or unfinished check must wait; only a finished check that is not a success fails at once.
def evaluate(check_runs: Sequence[Mapping[str, object]], required: Sequence[str] = REQUIRED_CHECKS) -> tuple[str, str]:
    """Return ``(state, detail)`` where state is ``pass``, ``fail`` or ``pending``."""
    # Only a newer run or attempt on the same ref can replace a prior result.
    latest: dict[tuple[str, str], Mapping[str, object]] = {}
    for run in sorted(check_runs, key=lambda r: (int(str(r.get("id") or 0)), int(str(r.get("run_attempt") or 1)))):
        latest[str(run.get("name")), str(run.get("head_branch") or "")] = run
    pending: list[str] = []
    for name in required:
        matches = [row for (key, _), row in latest.items() if key == name]
        if not matches:
            pending.append(name)
        for run in matches:
            if run.get("status") != "completed":
                pending.append(name)
            elif run.get("conclusion") != "success":
                return "fail", f"{name} concluded {run.get('conclusion')}"
    if pending:
        return "pending", "waiting for " + ", ".join(pending)
    return "pass", "all required checks succeeded"


# The push workflow checks the commit that GitHub received. Restrict the result to that workflow and exact SHA.
def _fetch_push_runs(repo: str, sha: str, *, timeout: float, tag: str | None = None) -> list[dict[str, object]]:
    out = subprocess.run(
        [
            "gh",
            "api",
            f"repos/{repo}/actions/workflows/checks.yml/runs?event=push&head_sha={sha}",
            "--paginate",
            "--jq",
            ".workflow_runs[]",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=timeout,
    ).stdout
    runs = (json.loads(line) for line in out.splitlines() if line.strip())
    results = []
    for run in runs:
        if run.get("head_sha") != sha or run.get("event") != "push":
            continue
        # head_branch alone cannot distinguish a branch and a tag with the same short name.
        title, ref = run.get("display_title"), run.get("head_branch")
        if ref == "main" and title == "Checks refs/heads/main":
            results.append({**run, "name": "checks"})
        elif tag and ref == tag and title == f"Checks refs/tags/{tag}":
            results.append({**run, "name": f"checks on {tag}"})
    return results


# Poll the check runs until the gate passes, fails or the timeout ends.
# Hosted jobs can finish after the candidate commit is selected.
def wait_for_gate(
    fetch: Callable[[float], Sequence[Mapping[str, object]]],
    timeout: float,
    interval: float = 20.0,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    required: Sequence[str] = REQUIRED_CHECKS,
) -> tuple[bool, str]:
    deadline = clock() + timeout
    detail = "waiting for " + ", ".join(required)
    while (remaining := deadline - clock()) > 0:
        try:
            state, outcome = evaluate(fetch(remaining), required)
        except subprocess.TimeoutExpired:
            break
        remaining = deadline - clock()
        if remaining <= 0:
            break
        if state != "pending":
            return state == "pass", outcome
        detail = outcome
        sleep(min(interval, remaining))
    return False, f"timeout: {detail}"


# Parse the arguments, run the gate and turn its result into the exit code.
def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repo")
    parser.add_argument("sha")
    parser.add_argument("--tag", help="also require the push checks for this exact release tag")
    parser.add_argument("--timeout", type=float, default=900.0)
    args = parser.parse_args(argv)
    sha = args.sha.lower()
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha):
        parser.error("provide a full release commit SHA")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("provide a finite positive timeout")
    required = REQUIRED_CHECKS
    if args.tag is not None:
        if not re.fullmatch(r"v[0-9]+[.][0-9]+[.][0-9]+(?:-rc[0-9]+)?", args.tag):
            parser.error("provide the exact release tag")
        required = (*required, f"checks on {args.tag}")
    ok, detail = wait_for_gate(
        lambda remaining: _fetch_push_runs(args.repo, sha, timeout=remaining, tag=args.tag),
        args.timeout,
        required=required,
    )
    print(("RELEASE GATE OK: " if ok else "RELEASE GATE FAILED: ") + detail, file=sys.stderr if not ok else sys.stdout)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
