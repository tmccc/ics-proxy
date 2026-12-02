#!/usr/bin/env python3
# Modified for the standalone iCS proxy repository.
"""Inspect recorded debts or reconcile one independently attested debt under offline ownership and verified zero."""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from dataclasses import fields
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ics_proxy_core.engine.managed_debt_evidence import ATTESTATIONS  # noqa: E402
from ics_proxy_core.engine.managed_debt_recovery import (  # noqa: E402
    debt_candidate,
    inspect_debt_candidates,
    reconcile_debt,
)
from ics_proxy_core.engine.security import SecurityError  # noqa: E402
from ics_proxy_core.engine.trial_config import private_json  # noqa: E402
from ics_proxy_core.engine.trial_resources import ResourceBook  # noqa: E402
from ics_proxy_core.engine.trial_session import preflight_native  # noqa: E402
from tools.trial_proxy import emit, native_spec, operator_journal  # noqa: E402


# The explicit actions have a read-only native observer and journal owner; none has a charger writer or listener.
async def run(
    action: str,
    config: Path,
    strategy: Path,
    evidence_path: Path | None,
    native_port: int = 80,
    *,
    kind: str | None = None,
) -> int:
    if type(native_port) is not int or not 1 <= native_port <= 65535:
        raise SecurityError("native HTTP port is invalid")
    if kind is None and (action == "reconcile" or evidence_path is not None):
        raise SecurityError("select an explicit debt kind to check or reconcile evidence")
    if kind is not None and kind not in ATTESTATIONS:
        raise SecurityError("operator debt kind is invalid")
    prepared = preflight_native(config)
    spec = native_spec(strategy, prepared)
    evidence = None
    if evidence_path is not None:
        assert kind is not None
        forbidden = [
            config,
            strategy,
            prepared.config.native_secret,
            prepared.config.certificate,
            prepared.config.private_key,
        ]
        forbidden += [
            p
            for p in (prepared.config.incoming_secret, prepared.config.upstream_secret, prepared.config.ca_file)
            if p is not None
        ]
        if evidence_path.resolve() in {p.resolve() for p in forbidden}:
            raise SecurityError("operator evidence must not alias a private configuration input")
        prepared.config.check_paths(evidence_path)
        evidence = ATTESTATIONS[kind].parse(private_json(evidence_path), recent=False)
    if action == "check":
        emit({"inputs_valid": True, "evidence_supplied": evidence is not None, "charger_changed": False})
        return 0
    if action == "reconcile" and evidence is None:
        raise SecurityError("reconciliation requires explicit independently verified operator evidence")
    prepared.observer.port = native_port
    with operator_journal(prepared.config, spec, inspect=action == "inspect") as journal:
        book = ResourceBook(journal, prepared.baseline)
        native = await prepared.observer.observe_handover()
        if kind is None:
            # Show the independent fields still needed without asserting their values or approving a recovery.
            candidates = inspect_debt_candidates(journal, book, spec, native)
            emit(
                {
                    "candidates": [
                        {
                            "kind": candidate_kind,
                            "candidate": candidate,
                            "required_operator_fields": sorted(
                                {field.name for field in fields(ATTESTATIONS[candidate_kind])} - candidate.keys()
                            ),
                        }
                        for candidate_kind, candidate in candidates.items()
                    ],
                    "charging_started": False,
                }
            )
        elif action == "inspect":
            emit({"candidate": debt_candidate(journal, book, spec, native, kind), "charging_started": False})
        else:
            assert evidence is not None
            emit(reconcile_debt(journal, book, spec, native, kind, evidence))
    return 0


# Default check never opens the journal or network; named reconciliation never retrieves or guesses a cloud ID.
def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", nargs="?", choices=("check", "inspect", "reconcile"), default="check")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--native-bounded-spec", type=Path, required=True)
    parser.add_argument(
        "--kind",
        choices=tuple(ATTESTATIONS),
        help="omit with inspect to list candidates. Required for reconcile or --evidence.",
    )
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--native-port", type=int, default=80)
    args = parser.parse_args()
    if args.kind is None and (args.action == "reconcile" or args.evidence is not None):
        parser.error("--kind is required for reconcile or --evidence")
    os.umask(0o077)
    try:
        return asyncio.run(
            run(args.action, args.config, args.native_bounded_spec, args.evidence, args.native_port, kind=args.kind)
        )
    except Exception as error:
        # Operator files and native error bodies are private; publish only the classified boundary failure.
        emit({"reconciliation_failed": type(error).__name__, "charging_started": False})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
