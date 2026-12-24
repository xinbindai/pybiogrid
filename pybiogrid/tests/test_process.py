from __future__ import annotations

import asyncio
import time

from pybiogrid.process import Command, run_capture
from pybiogrid.status import Status


async def test_capture_stdout_and_exit_code():
    result = await run_capture(["bash", "-c", "echo hello; echo oops >&2"])
    assert result.ok and result.returncode == 0
    assert result.stdout.strip() == "hello"
    assert result.stderr.strip() == "oops"


async def test_non_zero_exit_is_failed():
    result = await run_capture(["bash", "-c", "exit 7"])
    assert result.status is Status.FAILED
    assert result.returncode == 7


async def test_missing_binary_is_failed_to_run():
    result = await run_capture(["/definitely/not/a/binary"])
    assert result.status is Status.FAILED_TO_RUN
    assert "Failed to launch" in result.stderr


async def test_output_is_written_to_files(tmp_path):
    out = tmp_path / "o.txt"
    err = tmp_path / "e.txt"
    result = await Command(
        ["bash", "-c", "echo body; echo trouble >&2"],
        stdout_path=str(out),
        stderr_path=str(err),
    ).run()
    assert result.ok
    assert out.read_text() == "body\n"
    assert err.read_text() == "trouble\n"


async def test_timeout_kills_the_process():
    started = time.monotonic()
    result = await Command(["bash", "-c", "sleep 30"], timeout=0.3).run()
    assert result.status is Status.FAILED
    assert result.killed
    assert "time limit" in result.message
    assert time.monotonic() - started < 10


async def test_timeout_kills_the_whole_process_group(tmp_path):
    """A child that outlives its parent must die too -- this is what makes
    killing a stuck `ssh` actually free the slot."""
    marker = tmp_path / "child.pid"
    script = (
        f"bash -c 'echo $$ > {marker}; sleep 30' & "
        "sleep 30"
    )
    result = await Command(["bash", "-c", script], timeout=0.5).run()
    assert result.killed

    await asyncio.sleep(0.3)
    child_pid = int(marker.read_text().strip())
    assert not process_is_alive(child_pid), "the grandchild survived the kill"


def process_is_alive(pid: int) -> bool:
    """True only if the process exists and has not exited.

    A reparented grandchild can linger as a zombie when PID 1 does not reap it
    (common inside containers), and a zombie still answers ``kill(pid, 0)`` --
    so check its state rather than its mere existence.
    """
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as handle:
            state = handle.read().rsplit(")", 1)[1].split()[0]
    except (FileNotFoundError, ProcessLookupError, IndexError):
        return False
    return state != "Z"


async def test_external_kill():
    command = Command(["bash", "-c", "sleep 30"])
    task = asyncio.create_task(command.run())
    await asyncio.sleep(0.2)
    assert command.is_running
    await command.kill("stuck")
    result = await task
    assert result.killed and result.message == "stuck"
    assert result.status is Status.FAILED


async def test_kill_on_a_finished_command_is_a_no_op():
    command = Command(["bash", "-c", "true"])
    result = await command.run()
    assert result.ok
    await command.kill("late")  # must not raise


async def test_commands_run_concurrently():
    started = time.monotonic()
    results = await asyncio.gather(
        *(run_capture(["bash", "-c", "sleep 0.4; echo ok"]) for _ in range(8))
    )
    elapsed = time.monotonic() - started
    assert all(r.ok for r in results)
    assert elapsed < 2.0, f"8 x 0.4s sleeps took {elapsed:.1f}s -- not concurrent"
