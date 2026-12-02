#!/usr/bin/env python3
# Modified for the standalone iCS proxy repository.
"""Reconcile a supported native history fault under exclusive offline journal ownership at verified zero."""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ics_proxy_core.engine.managed_native_repair import (  # noqa: E402
    interrupted_audit_digests,
    retry_interrupted_audit,
)
from ics_proxy_core.engine.native_history_recovery import (  # noqa: E402
    acknowledge_history_policy,
    acknowledge_start_attempts,
)
from ics_proxy_core.engine.security import SecurityError  # noqa: E402
from ics_proxy_core.engine.trial_handover_evidence import require_digest  # noqa: E402
from ics_proxy_core.engine.trial_resources import ResourceBook  # noqa: E402
from ics_proxy_core.engine.trial_session import open_native_journal, preflight_native  # noqa: E402
from tools.trial_proxy import emit, native_spec, operator_journal  # noqa: E402


# No listener, charger writer or service lifecycle is available through this deliberately small operator tool.
async def run(action: str, config_path: Path, spec_path: Path, *, audit_digest: str | None = None) -> int:
    if (audit_digest is not None) != (action == "retry-native-audit"):
        raise SecurityError("retry-native-audit requires the exact audit digest from inspect-native-audit")
    if audit_digest is not None:
        require_digest(audit_digest)
    prepared = preflight_native(config_path)
    spec = native_spec(spec_path, prepared)
    if action == "check":
        emit({"inputs_valid": True, "offline_only": True, "charger_changed": False})
        return 0
    if action == "inspect-native-audit":
        with operator_journal(prepared.config, spec, inspect=True) as journal:
            emit({"interrupted_audit_digests": interrupted_audit_digests(journal), "charger_changed": False})
        return 0
    journal = open_native_journal(prepared.config.journal, prepared.config.identity, spec, require_existing=True)
    try:
        book = ResourceBook(journal, prepared.baseline)
        native = await prepared.observer.observe_handover()
        if action == "retry-native-audit":
            assert audit_digest is not None
            emit(retry_interrupted_audit(journal, book, spec, native, audit_digest))
            return 0
        reconcile = acknowledge_start_attempts if action == "reconcile-start-attempts" else acknowledge_history_policy
        emit(reconcile(journal, book, spec, native))
    finally:
        journal.close()
    return 0


# A named acknowledgement is required; the default only validates private inputs without opening the journal.
def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        nargs="?",
        choices=("check", "acknowledge", "reconcile-start-attempts", "inspect-native-audit", "retry-native-audit"),
        default="check",
    )
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--native-bounded-spec", type=Path, required=True)
    parser.add_argument("--audit-digest", help="Exact digest from inspect-native-audit when retrying a native audit.")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        return asyncio.run(run(args.action, args.config, args.native_bounded_spec, audit_digest=args.audit_digest))
    except Exception as error:
        # This operator boundary never publishes private native bodies, credential paths or peer error strings.
        emit({"acknowledgement_failed": type(error).__name__, "charging_started": False})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
