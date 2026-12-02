# Modified for the standalone iCS proxy repository.
"""Package pinning and Core restart tests for the Docker client installer."""

from __future__ import annotations

import hashlib
import io
import json
import os
import socket
import subprocess
import sys
import tarfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.test_qualification_evidence import project
from tests.tool_loader import load_tool
from tools import ha_restart
from tools.qualification_snapshot import freeze

deploy = load_tool("deploy_ha")


# Intent: an unchecked archive excludes untracked code and marks local changes to files it actually ships.
# Intent: Package tracked integration files even when deploy checks are skipped.
# Why: Local scratch files must stay outside the Home Assistant package.
def test_unchecked_archive_only_packages_tracked_component_files(tmp_path, monkeypatch) -> None:
    integration = Path("custom_components/ics_proxy")
    repo = project(tmp_path / "repo", {str(integration / "__init__.py"): "VALUE = 1\n", ".gitignore": "*.pyc\nBUILD\n"})
    monkeypatch.setattr(deploy, "ROOT", repo)
    (repo / integration / "ignored.pyc").touch()
    (repo / "unrelated.py").touch()
    _, bundle, expected = deploy.prepare_archive(integration, tmp_path, skip_checks=True, collection_executors=None)
    assert set(expected) == {"__init__.py", "BUILD"}
    with tarfile.open(fileobj=io.BytesIO(bundle)) as archive:
        build = archive.extractfile("BUILD").read().decode().strip()
    assert "+dirty" not in build

    (repo / integration / "addition.py").write_text("VALUE = 2\n")
    _, bundle, expected = deploy.prepare_archive(integration, tmp_path, skip_checks=True, collection_executors=None)
    assert set(expected) == {"__init__.py", "BUILD"}
    with tarfile.open(fileobj=io.BytesIO(bundle)) as archive:
        assert archive.extractfile("BUILD").read().decode() == build + "\n"

    (repo / integration / "__init__.py").write_text("VALUE = 3\n")
    _, bundle, expected = deploy.prepare_archive(integration, tmp_path, skip_checks=True, collection_executors=None)
    assert set(expected) == {"__init__.py", "BUILD"}
    with tarfile.open(fileobj=io.BytesIO(bundle)) as archive:
        assert archive.extractfile("BUILD").read().decode() == build + "+dirty\n"


# Intent: .env parsing ignores comments and blank lines and strips quotes.
# Why: the real .env mixes all three, and a quote left on a value breaks the host name.
def test_parse_env_handles_comments_and_quotes() -> None:
    env = deploy.parse_env("# note\n\nHA_HOST=\"ha.local\"\nHA_SSH_USER = admin \nHA_SSH_KEY='~/.ssh/key'\n")

    assert env == {"HA_HOST": "ha.local", "HA_SSH_USER": "admin", "HA_SSH_KEY": "~/.ssh/key"}


# Intent: restart completion needs a new Core lifetime after the request.
# Why: refusal or an answering old process must not look like a successful deployment.
@pytest.mark.parametrize("outcome", ["rejected", "unchanged", "replaced"])
def test_restart_requires_a_new_lifetime(monkeypatch, outcome) -> None:
    lifetime = [1]
    elapsed = [0.0]
    requests = []

    # Advance the test clock without waiting for the production deadline.
    def sleep(seconds: float) -> None:
        elapsed[0] += seconds

    # Report a successful config check, followed by the selected restart response.
    def request(path: str, *, post: bool) -> dict[str, str]:
        assert post
        requests.append(path)
        if path.endswith("check_config"):
            return {"result": "valid"}
        if outcome == "rejected":
            raise ha_restart.ResponseError("HTTP 500")
        if outcome == "replaced":
            lifetime[0] = 2
        return {}

    api = SimpleNamespace(request=request)
    monkeypatch.setattr(ha_restart, "time", SimpleNamespace(monotonic=lambda: elapsed[0], sleep=sleep))
    if outcome == "rejected":
        with pytest.raises(ha_restart.ResponseError, match="HTTP 500"):
            ha_restart.restart(api, 1, lambda: lifetime[0], timeout=1)
        assert elapsed == [0.0]
    elif outcome == "unchanged":
        with pytest.raises(ha_restart.RestartError, match="verified new Core lifetime"):
            ha_restart.restart(api, 1, lambda: lifetime[0], timeout=1)
    else:
        ha_restart.restart(api, 1, lambda: lifetime[0], timeout=1)
    assert requests == ["/config/core/check_config", "/services/homeassistant/restart"]


# Intent: connecting to a Linux loopback port proves the accepted socket belongs to the chosen process.
# Why: host-network Docker containers can reach services owned by another container.
def test_container_proof_uses_the_accepted_socket_owner(monkeypatch) -> None:
    lifetime = (os.getpid(), "synthetic-start")
    monkeypatch.setattr(ha_restart, "core_lifetime", lambda: lifetime)
    with socket.socket() as listener, ThreadPoolExecutor(max_workers=1) as pool:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(3)
        accepted = pool.submit(listener.accept)
        connection = ha_restart.connect_to_core(listener.getsockname()[1], lifetime)
        try:
            server, _ = accepted.result(timeout=3)
            with server:
                assert connection.sock is not None and ha_restart.owns_connection(lifetime[0], connection.sock)
        finally:
            connection.close()


# Intent: the Docker installer sends bytes from the validated snapshot after checkout edits.
# Why: qualification pins the release candidate before an install can consume it.
def test_checked_deployment_packages_only_the_pinned_snapshot(tmp_path, monkeypatch):
    domain = "ics_proxy"
    component = f"custom_components/{domain}/main.py"
    installer = "tools/ha_container_deploy.py"
    source = project(tmp_path / "checkout", {component: "# pinned\n", installer: "# pinned installer\n"})
    monkeypatch.setattr(deploy, "ROOT", source)
    capture = []

    # Change the live checkout only after the validation boundary has returned its own pinned source.
    def checked(root, collection_executors, *, snapshot, domain):
        assert domain == "ics_proxy"
        metadata = freeze(root, snapshot / "source")
        (snapshot / "snapshot.json").write_text(json.dumps(metadata))
        (root / component).write_text("# changed\n")
        (root / installer).write_text("# changed installer\n")
        capture.append(metadata["commit"][:12])

    # Inspect the outbound archive and its byte-for-byte digest map without opening a connection.
    def receive(data, expected):
        with tarfile.open(fileobj=io.BytesIO(data), mode="r") as archive:
            assert sorted(archive.getnames()) == ["BUILD", "main.py"]
            assert archive.extractfile("main.py").read() == b"# pinned\n"
            assert archive.extractfile("BUILD").read().decode() == capture[0] + "\n"
            assert expected == {
                member.name: hashlib.sha256(archive.extractfile(member).read()).hexdigest() for member in archive
            }
        capture.append("sent")

    monkeypatch.setattr(deploy, "run_checks", checked)
    original_run = subprocess.run

    # Pass Git through, replacing only the outward install.
    def transport(command, **kwargs):
        if command[0] != "docker":
            return original_run(command, **kwargs)
        if command[1] == "inspect":
            assert command[-1] == "unit-home-assistant"
            return subprocess.CompletedProcess(command, 0, stdout="a" * 64 + "\n")
        assert command[3] == "a" * 64
        assert command[-3] == "# pinned installer\n" and command[-2] == domain
        receive(kwargs["input"], json.loads(command[-1]))
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(deploy.subprocess, "run", transport)
    args = ["--domain", domain, "--container", "unit-home-assistant", "--batch", "--yes"]
    monkeypatch.setattr(sys, "argv", ["deploy_ha.py", *args])
    assert deploy.main() == 0 and capture[-1] == "sent"


# Intent: declining an interactive install or omitting batch consent stops before deployment preparation.
# Intent: Require explicit consent before starting a Home Assistant install.
# Why: A direct install can change the running integration even without a restart.
@pytest.mark.parametrize("restart", [False, True])
def test_install_requires_confirmation_before_resolving_container(monkeypatch, restart) -> None:
    args = ["deploy_ha.py", "--container", "unit-home-assistant", *(["--restart"] if restart else [])]
    monkeypatch.setattr(deploy, "container_id", lambda _: pytest.fail("container selected before consent"))
    monkeypatch.setattr(sys, "argv", [*args, "--batch"])
    with pytest.raises(SystemExit, match="requires --yes"):
        deploy.main()

    monkeypatch.setattr(sys, "argv", args)
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr("builtins.input", lambda _: "n")
    assert deploy.main() == 0
