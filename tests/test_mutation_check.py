"""Collection failures identify a caught mutant only when the changed module is named."""

import subprocess

import pytest

from tools import mutation_check


# Intent: Credit a collection failure only when it names the mutated module.
# Why: An independent test environment failure gives no evidence that the mutation was caught.
@pytest.mark.parametrize(
    "code,location,caught",
    [(2, "engine/target.py", True), (2, "engine/other.py", False), (3, "engine/target.py", False)],
)
def test_mutant_collection_failures_need_exact_changed_module(tmp_path, monkeypatch, code, location, caught):
    monkeypatch.setattr(mutation_check, "ROOT", tmp_path)
    result = subprocess.CompletedProcess(
        [], code, f"___ ERROR collecting tests/test_target.py ___\n{location}:5: in <module>", ""
    )
    monkeypatch.setattr(mutation_check.subprocess, "run", lambda *args, **kwargs: result)
    if caught:
        assert not mutation_check._tests_pass(["tests"], mutant=tmp_path / "engine/target.py")
    else:
        with pytest.raises(mutation_check.InvalidTestRunError):
            mutation_check._tests_pass(["tests"], mutant=tmp_path / "engine/target.py")
    with pytest.raises(mutation_check.InvalidTestRunError):
        mutation_check._tests_pass(["tests"])


# Intent: Record a mutant’s import failure and restore the original source.
# Why: A breaking mutation should not abort later mutation cases or leave its code behind.
def test_import_failure_counts_as_caught_and_source_is_restored(tmp_path, monkeypatch):
    monkeypatch.setattr(mutation_check, "ROOT", tmp_path)
    source = tmp_path / "model.py"
    original = "def enabled(value):\n    return value > 0\n\nassert enabled(1)\n"
    source.write_text(original)
    (tmp_path / "test_model.py").write_text("import model\n\ndef test_enabled():\n    assert model.enabled(1)\n")

    results = list(mutation_check.run(source, ["test_model.py"]))
    assert [survived for _, survived in results] == [False, False]
    assert source.read_text() == original


# Intent: Run mutation tests with an absolute selector in both exported and Git source trees.
# Why: Each test must import the staged copy and leave the working bytes untouched.
@pytest.mark.parametrize("checkout", [False, True], ids=["export", "git"])
def test_private_mutants_preserve_working_bytes(tmp_path, monkeypatch, checkout):
    monkeypatch.setattr(mutation_check, "ROOT", tmp_path)
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    original = "# café\r\ndef enabled(value):\r\n    return value > 0\r\n".encode()
    source = tmp_path / "model.py"
    if checkout:
        subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
        source.write_text("raise AssertionError('the index is stale')\n")
        subprocess.run(["git", "add", "model.py"], cwd=tmp_path, check=True)
    source.write_bytes(original)
    (tmp_path / "private.log").write_text("unrelated")
    test = tmp_path / "test_model.py"
    test.write_text(
        "from pathlib import Path\n"
        "import model\n"
        "def test_enabled():\n"
        "    assert Path(model.__file__).parent == Path.cwd() == Path(__file__).parent\n"
        f"    assert Path.cwd() != Path({str(tmp_path)!r})\n"
        "    assert not Path('private.log').exists()\n"
        "    assert model.enabled(1)\n"
    )
    results = list(mutation_check.run(source, [str(test) + "::test_enabled"]))
    assert [survived for _, survived in results] == [False, False]
    assert source.read_bytes() == original


# Intent: Edit the original source during baseline and mutant execution.
# Why: A concurrent edit must invalidate the result and survive cleanup.
@pytest.mark.parametrize("during_mutant", [False, True])
def test_concurrent_edit_is_preserved(tmp_path, monkeypatch, during_mutant):
    monkeypatch.setattr(mutation_check, "ROOT", tmp_path)
    source = tmp_path / "model.py"
    source.write_text("def enabled(value):\n    return value > 0\n")
    original = source.read_bytes()
    (tmp_path / "test_model.py").write_text(
        "from pathlib import Path\n"
        "import model\n"
        "def test_edit():\n"
        f"    source = Path({str(source)!r})\n"
        f"    assert source.read_bytes() == {original!r}\n"
        f"    if (model.enabled(1) is not True) == {during_mutant!r}:\n"
        "        source.write_bytes(source.read_bytes() + b'# edit\\n')\n"
    )
    with pytest.raises(mutation_check.InvalidTestRunError, match="working source changed"):
        list(mutation_check.run(source, ["test_model.py"]))
    assert source.read_bytes() == original + b"# edit\n"


# Intent: Interrupt a staged mutant before pytest can report a result.
# Why: Cleanup must still discard its private tree and preserve the original source.
@pytest.mark.parametrize("failure", [KeyboardInterrupt, subprocess.TimeoutExpired])
def test_disposable_mutation_directory_owns_cleanup(tmp_path, monkeypatch, failure):
    monkeypatch.setattr(mutation_check, "ROOT", tmp_path)
    source = tmp_path / "model.py"
    original = b"def enabled(value):\r\n    return value > 0\r\n"
    source.write_bytes(original)
    directories = []

    # Let the unmodified baseline pass, then interrupt execution in a disposable mutant tree.
    def interrupt(command, *, cwd, **kwargs):
        directories.append(cwd)
        assert cwd != tmp_path and source.read_bytes() == original
        if len(directories) == 1:
            return subprocess.CompletedProcess(command, 0, "", "")
        assert (cwd / source.name).read_bytes() != original
        if failure is KeyboardInterrupt:
            raise KeyboardInterrupt
        raise subprocess.TimeoutExpired(command, 1)

    monkeypatch.setattr(mutation_check.subprocess, "run", interrupt)
    if failure is KeyboardInterrupt:
        with pytest.raises(KeyboardInterrupt):
            list(mutation_check.run(source, ["test_model.py"]))
    else:
        assert [survived for _, survived in mutation_check.run(source, ["test_model.py"])] == [False, False]
    assert source.read_bytes() == original and all(not path.exists() for path in directories)


# Intent: Change the staged source during the baseline run.
# Why: A compromised baseline invalidates the comparison even if the checkout stays intact.
def test_mutation_rejects_staged_baseline_edit(tmp_path, monkeypatch):
    monkeypatch.setattr(mutation_check, "ROOT", tmp_path)
    source = tmp_path / "model.py"
    original = b"def enabled(value):\n    return value > 0\n"
    source.write_bytes(original)
    (tmp_path / "test_model.py").write_text(
        "from pathlib import Path\ndef test_edit():\n    Path('model.py').write_text('# changed during baseline')\n"
    )
    with pytest.raises(mutation_check.InvalidTestRunError, match="changed the staged target"):
        list(mutation_check.run(source, ["test_model.py"]))
    assert source.read_bytes() == original
