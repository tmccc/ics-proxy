#!/usr/bin/env python3
# Modified for the standalone iCS proxy repository.
"""Measure how well the tests guard one source file by mutating its conditions.

For every comparison, ``and``/``or``, ``not`` and non-constant ``return`` in the target file this
tool applies one change, runs pytest, and reports mutants that no test noticed (survivors).
Survivors mark logic that can change without a failing test, so they show where a test is
missing or too weak. Run it on small pure modules, for example::

    python tools/mutation_check.py ics_proxy_core/frames.py \\
        tests/test_frames.py

Everything after the target is passed to pytest (default: ``tests``). Each pytest run uses a private
copy of the current source. A hanging mutant counts as caught (timeout). Some survivors are equivalent
mutants (the changed code behaves identically); judge each one by reading the reported line.
"""

from __future__ import annotations

import ast
import copy
import os
import re
import signal
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TIMEOUT_SECONDS = 240
_SWAP: dict[type[ast.cmpop], type[ast.cmpop]] = {
    ast.Eq: ast.NotEq,
    ast.NotEq: ast.Eq,
    ast.In: ast.NotIn,
    ast.NotIn: ast.In,
    ast.Lt: ast.GtE,
    ast.GtE: ast.Lt,
    ast.Gt: ast.LtE,
    ast.LtE: ast.Gt,
    ast.Is: ast.IsNot,
    ast.IsNot: ast.Is,
}


@dataclass(frozen=True)
class Mutant:
    kind: str
    line: int
    index: int  # position of the node in ast.walk order
    op_index: int = 0


class InvalidTestRunError(RuntimeError):
    """An unusable test run cannot establish mutation detection or coverage."""


# List every mutation site of a module in a stable order.
# The same site list must be reproducible across runs so survivors can be compared.
def find_mutants(tree: ast.AST) -> list[Mutant]:
    mutants: list[Mutant] = []
    for index, node in enumerate(ast.walk(tree)):
        line = getattr(node, "lineno", 0)
        if isinstance(node, ast.Compare):
            mutants += [Mutant("compare", line, index, i) for i, op in enumerate(node.ops) if type(op) in _SWAP]
        elif isinstance(node, ast.BoolOp):
            mutants.append(Mutant("boolop", line, index))
        elif isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
            mutants.append(Mutant("not", line, index))
        elif isinstance(node, ast.Return) and node.value is not None and not isinstance(node.value, ast.Constant):
            mutants.append(Mutant("return", line, index))
    return mutants


# Swap one child node in a syntax tree for another, wherever it hangs.
# The `not` mutant replaces a node by its operand, and ast has no helper for that.
def _replace_child(tree: ast.AST, old: ast.AST, new: ast.AST) -> None:
    for parent in ast.walk(tree):
        for name, value in ast.iter_fields(parent):
            if value is old:
                setattr(parent, name, new)
            elif isinstance(value, list):
                for i, item in enumerate(value):
                    if item is old:
                        value[i] = new


# Produce the source text of the module with exactly one mutation applied.
# One change per run attributes a surviving mutant to one specific condition.
def apply_mutant(tree: ast.AST, mutant: Mutant) -> str:
    clone = copy.deepcopy(tree)
    node = list(ast.walk(clone))[mutant.index]
    if mutant.kind == "compare":
        assert isinstance(node, ast.Compare)
        node.ops[mutant.op_index] = _SWAP[type(node.ops[mutant.op_index])]()
    elif mutant.kind == "boolop":
        assert isinstance(node, ast.BoolOp)
        node.op = ast.Or() if isinstance(node.op, ast.And) else ast.And()
    elif mutant.kind == "not":
        assert isinstance(node, ast.UnaryOp)
        _replace_child(clone, node, node.operand)
    elif mutant.kind == "return":
        assert isinstance(node, ast.Return)
        node.value = ast.Constant(value=None)
    ast.fix_missing_locations(clone)
    return ast.unparse(clone)


# Run pytest for the chosen tests and report whether all of them passed.
# A mutant survives only when the tests stay green; a hanging mutant counts as caught.
def _tests_pass(pytest_args: list[str], *, root: Path | None = None, mutant: Path | None = None) -> bool:
    root = root or ROOT
    command = [
        sys.executable,
        "-B",
        "-m",
        "pytest",
        "-q",
        "-x",
        "--tb=short",
        "-p",
        "no:cacheprovider",
        f"--rootdir={root}",
        *pytest_args,
    ]
    try:
        # Equal-sized mutants can share mtime; a fresh cache namespace prevents reading another mutant's bytecode.
        with tempfile.TemporaryDirectory(prefix="mutation-cache-", dir=os.environ.get("TMPDIR")) as cache:
            env = {**os.environ, "PYTHONPATH": str(root), "PYTHONPYCACHEPREFIX": cache, "PYTHONDONTWRITEBYTECODE": "1"}
            result = subprocess.run(command, cwd=root, env=env, capture_output=True, text=True, timeout=TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        return False  # a hanging mutant is noticed by the tests
    if result.returncode == 0:
        return True
    report = result.stdout + result.stderr
    if result.returncode == 1 and re.search(r"^(?:FAILED|ERROR) |\b[1-9][0-9]* (?:failed|error)", report, re.MULTILINE):
        return False
    if result.returncode == 2 and mutant is not None and re.search(r"^_+ ERROR collecting ", report, re.MULTILINE):
        # A collection failure naming the mutated module proves a real difference from the checked baseline.
        resolved = mutant.resolve()
        target = re.escape((resolved.relative_to(root) if resolved.is_relative_to(root) else resolved).as_posix())
        if re.search(rf"(?:^|/){target}(?::\d+|\))", report, re.MULTILINE):
            return False
    raise InvalidTestRunError(f"pytest did not execute a usable test run (exit {result.returncode})")


# Take one snapshot of working bytes. Include new Python tests and helpers without copying untracked state.
def _inputs(target: Path) -> dict[Path, bytes]:
    if (ROOT / ".git").exists():
        names = subprocess.check_output(["git", "ls-files", "-z", "--cached"], cwd=ROOT)
        names += subprocess.check_output(
            [
                "git",
                "ls-files",
                "-z",
                "--others",
                "--exclude-standard",
                "--",
                ":(top,glob)test_*.py",
                "tests*/*.py",
                "ics_proxy_core/*.py",
                "custom_components/ics_proxy/*.py",
                "tools/*.py",
            ],
            cwd=ROOT,
        )
        paths = {ROOT / os.fsdecode(name) for name in names.split(b"\0") if name}
    else:
        # Exported sources and standalone test projects have no Git inventory.
        paths = {ROOT / "pyproject.toml", *ROOT.glob("*.py"), *ROOT.glob("tests/fixtures/*.sanitized.json")}
        for package in ("ics_proxy_core", "custom_components", "tools", "tests*"):
            paths.update(ROOT.glob(f"{package}/**/*.py"))
    paths.add(target)
    files = {}
    for path in paths:
        if not path.exists():
            continue
        if not path.is_file() or path.resolve() != path:
            raise InvalidTestRunError("mutation inputs must be ordinary project files")
        files[path.relative_to(ROOT)] = path.read_bytes()
    return files


# Each execution gets the same source bytes except for the one intended change.
def run(target: Path, pytest_args: list[str]) -> Iterator[tuple[Mutant, bool]]:
    if not target.is_relative_to(ROOT) or target.resolve() != target or target.suffix != ".py" or not target.is_file():
        raise InvalidTestRunError("choose an ordinary Python file inside the source tree")
    relative = target.relative_to(ROOT)
    inputs = _inputs(target)
    original = inputs[relative]
    tree = ast.parse(original)
    args = [arg.removeprefix(str(ROOT) + os.sep) for arg in pytest_args]

    # Stage a fresh baseline or mutant and reject edits to either copy of the target.
    def execute(change: bytes | None = None) -> bool:
        with tempfile.TemporaryDirectory(prefix="mutation-source-", dir=os.environ.get("TMPDIR")) as directory:
            root = Path(directory)
            source = root / relative
            expected = original if change is None else change
            for name, data in inputs.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(expected if name == relative else data)
            passed = _tests_pass(args, root=root, mutant=source if change is not None else None)
            if not source.is_file() or source.read_bytes() != expected:
                raise InvalidTestRunError("the test run changed the staged target source")
            if not target.is_file() or target.read_bytes() != original:
                raise InvalidTestRunError("the working source changed during mutation testing")
            return passed

    if not execute():
        raise InvalidTestRunError("the unmodified test baseline must pass before mutation testing")
    for mutant in find_mutants(tree):
        yield mutant, execute(apply_mutant(tree, mutant).encode())


# Read the target file and the test selection, print the surviving mutants and a summary line.
# Survivors point at conditions no test constrains; the exit code is 1 when any survived.
def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        print(__doc__)
        return 2
    # Allow temporary directory cleanup on SIGTERM as well as Ctrl+C.
    signal.signal(signal.SIGTERM, lambda signum, frame: sys.exit(128 + signum))
    target = (ROOT / args[0]).absolute()
    pytest_args = args[1:] or ["tests"]
    survivors: list[Mutant] = []
    total = 0
    try:
        for mutant, survived in run(target, pytest_args):
            total += 1
            if survived:
                survivors.append(mutant)
                print(f"SURVIVED {mutant.kind} at line {mutant.line}", flush=True)
    except InvalidTestRunError as error:
        print(f"INVALID mutation run: {error}", file=sys.stderr)
        return 2
    print(f"{total} mutants, {len(survivors)} survived, {total - len(survivors)} caught")
    return 1 if survivors else 0


if __name__ == "__main__":
    raise SystemExit(main())
