from __future__ import annotations

import os
import stat
import sys
import textwrap

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from pybiogrid.config import RunConfig  # noqa: E402
from pybiogrid.nodes import ComputingNode  # noqa: E402


@pytest.fixture
def workdir(tmp_path):
    path = tmp_path / "work"
    path.mkdir()
    return str(path)


@pytest.fixture
def numbers_file(tmp_path):
    """A text file with 100 numbered lines and some blank lines mixed in."""
    path = tmp_path / "input.txt"
    lines = []
    for i in range(1, 101):
        lines.append(str(i))
        if i % 25 == 0:
            lines.append("")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return str(path)


@pytest.fixture
def json_file(tmp_path):
    path = tmp_path / "input.json"
    path.write_text(
        '{"meta": {"run": 1}, "data": {"records": ['
        + ", ".join(f'{{"id": {i}, "value": {i * 2}}}' for i in range(1, 41))
        + "]}}",
        encoding="utf-8",
    )
    return str(path)


def write_script(path, body: str) -> str:
    path.write_text(textwrap.dedent(body), encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)
    return str(path)


@pytest.fixture
def echo_script(tmp_path):
    """Prints one output line per input line; writes a marker to stderr."""
    return write_script(
        tmp_path / "echo_slice.sh",
        """\
        #!/usr/bin/env bash
        set -euo pipefail
        while read -r line; do
            [ -z "$line" ] && continue
            echo "out:$line"
        done < "$1"
        echo "done $1" >&2
        """,
    )


@pytest.fixture
def local_nodes(workdir):
    """Three local 'nodes' with different slot counts, distinguishable by name."""
    return [
        ComputingNode(host="alpha", slots=1, workdir=workdir, is_local=True, group_id=0),
        ComputingNode(host="beta", slots=2, workdir=workdir, is_local=True, group_id=1),
        ComputingNode(host="gamma", slots=4, workdir=workdir, is_local=True, group_id=2),
    ]


@pytest.fixture
def base_config(workdir):
    return RunConfig(
        workdir=workdir,
        quiet=True,
        poll_interval=0.005,
        progress_interval=3600.0,
        stuck_check_interval=3600.0,
    )
