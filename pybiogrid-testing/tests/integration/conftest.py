"""Fixtures for the single-machine SSH integration layer."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "harness"))

from sshlab import LabUnavailable, SshLab, lab_requirements  # noqa: E402


def pytest_configure(config):
    config.addinivalue_line("markers", "chaos: breaks nodes on purpose")


def integration_blockers() -> list[str]:
    """Everything standing between us and a real SSH test run."""
    import importlib.util

    blockers: list[str] = []
    if importlib.util.find_spec("pybiogrid") is None:
        blockers.append(
            "pybiogrid is not importable (pip install -e /path/to/pybiogrid)"
        )
    blockers.extend(lab_requirements())
    return blockers


def pytest_collection_modifyitems(config, items):
    """Skip loudly, with the reason attached to every test.

    Deliberately not ``collect_ignore_glob``: that drops the tests from the
    report entirely, so a run where nothing executed looks identical to a run
    where there was nothing to execute. For a suite whose whole point is to
    stop the SSH path going untested, silence is the wrong default.
    """
    blockers = integration_blockers()
    if not blockers:
        return
    reason = "SSH integration layer unavailable: " + "; ".join(blockers)
    marker = pytest.mark.skip(reason=reason)
    for item in items:
        if Path(str(item.fspath)).parent == Path(__file__).parent:
            item.add_marker(marker)


@pytest.fixture
def tmp_path():
    """A scratch directory the lab's other Unix users can read.

    pytest's own ``tmp_path`` sits under a 0700 directory, so the node users
    could not execute the worker scripts that the tests put there.
    """
    path = Path(tempfile.mkdtemp(prefix="pybiogrid-test-", dir="/var/tmp"))
    path.chmod(0o755)
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture(scope="session")
def ssh_lab():
    """Three real sshd nodes with 1, 2 and 4 advertised cores.

    Session-scoped: creating users and starting sshd costs a second or two per
    node, and nothing a test does leaves the lab unusable (the node-killing
    tests restart what they break).
    """
    problems = lab_requirements()
    if problems:
        pytest.skip("SSH lab unavailable: " + "; ".join(problems))
    lab = SshLab()
    try:
        lab.start(["alpha", "beta", "gamma"])
    except LabUnavailable as exc:
        lab.stop()
        pytest.skip(f"SSH lab could not start: {exc}")
    try:
        yield lab
    finally:
        lab.stop()


@pytest.fixture(scope="session")
def node_cores():
    """Deliberately uneven, so `even` and `weighted` cannot agree."""
    return {"alpha": 1, "beta": 2, "gamma": 4}


@pytest.fixture
def nodes_file(ssh_lab, node_cores, tmp_path) -> Path:
    """A pybiogrid node config pointing at the lab, with explicit core counts."""
    import json

    document = {
        "nodes": [
            node.node_entry(node_cores[node.name], node.home / "client_key")
            for node in ssh_lab.nodes
        ]
    }
    path = tmp_path / "nodes.json"
    path.write_text(json.dumps(document, indent=2), encoding="utf-8")
    return path


@pytest.fixture
def autodetect_nodes_file(ssh_lab, tmp_path) -> Path:
    """Same cluster, but cores: 0 -- pybiogrid must ask each node over ssh."""
    import json

    nodes = []
    for node in ssh_lab.nodes:
        entry = node.node_entry(0, node.home / "client_key")
        entry["cores"] = 0
        nodes.append(entry)
    path = tmp_path / "nodes_autodetect.json"
    path.write_text(json.dumps({"nodes": nodes}, indent=2), encoding="utf-8")
    return path


@pytest.fixture
def worker(tmp_path) -> Path:
    """A POSIX-sh worker that stamps each line with the user who ran it.

    Every lab node is a different Unix user on the same host, so `whoami` --
    not `hostname` -- is what identifies the node in the merged output.
    """
    path = tmp_path / "worker.sh"
    path.write_text(
        "#!/bin/sh\n"
        "set -eu\n"
        'while read -r n; do\n'
        '  [ -z "$n" ] && continue\n'
        '  echo "$(whoami) $n"\n'
        "done < \"$1\"\n",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


@pytest.fixture
def input_file(tmp_path) -> Path:
    path = tmp_path / "input.txt"
    path.write_text("\n".join(str(i) for i in range(1, 601)) + "\n", encoding="utf-8")
    return path


@pytest.fixture
def run_grid(tmp_path):
    """Invoke the real CLI as a subprocess, so the entry point is covered too."""

    def _run(*args: str, timeout: float = 300) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "pybiogrid.cli", *args],
            capture_output=True, text=True, timeout=timeout,
            env={**os.environ, "PYTHONUNBUFFERED": "1"},
        )

    return _run
