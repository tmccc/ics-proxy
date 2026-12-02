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
