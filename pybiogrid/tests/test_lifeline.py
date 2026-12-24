"""The remote wrapper that makes a job die with its ssh connection.

Run through real local shells: a new session with a pipe on stdin is what sshd
gives a remote command.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import time

import pytest

from pybiogrid.nodes import tie_to_connection
from pybiogrid.process import Command

SHELLS = [s for s in ("sh", "dash", "bash") if shutil.which(s)]


def start(shell, command, cleanup="", stdin=subprocess.PIPE):
    return subprocess.Popen(
        [shell, "-c", tie_to_connection(command, cleanup)], stdin=stdin,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
    )


def group_alive(pgid):
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False


@pytest.mark.parametrize("shell", SHELLS)
async def test_output_exit_code_and_cleanup_survive(shell, tmp_path):
    victim = tmp_path / "slice"
    victim.touch()
    command = tie_to_connection("sh -c 'echo out; exit 7'", f"rm -f {victim}")
    result = await Command([shell, "-c", command], lifeline=True, timeout=10).run()
    assert (result.returncode, result.stdout, result.stderr) == (7, "out\n", "")
    assert not victim.exists()


def test_job_and_its_children_die_when_the_connection_closes():
    # All shells at once: the SIGKILL follow-up makes each one take 2s.
    jobs = {shell: start(shell, "sh -c 'sleep 300 & sleep 300'") for shell in SHELLS}
    for process in jobs.values():
        process.stdin.write(b"\n")
        process.stdin.flush()
    time.sleep(0.3)
    assert [s for s, p in jobs.items() if p.poll() is not None] == []
    for process in jobs.values():
        process.stdin.close()
    for process in jobs.values():
        process.wait(timeout=5)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and any(group_alive(p.pid) for p in jobs.values()):
        time.sleep(0.05)
    assert [s for s, p in jobs.items() if group_alive(p.pid)] == []


def test_job_is_left_alone_when_stdin_was_never_connected():
    """``ssh -n``: immediate end-of-file must not be taken for a lost master."""
    jobs = {
        shell: start(shell, "sh -c 'sleep 0.5; echo done'", stdin=subprocess.DEVNULL)
        for shell in SHELLS
    }
    for shell, process in jobs.items():
        out, _ = process.communicate(timeout=10)
        assert (shell, process.returncode, out) == (shell, 0, b"done\n")
