"""Asyncio subprocess plumbing.

Everything the master node does to a computing node -- probing core counts,
creating work directories, rsyncing data, running a slice -- goes through
:class:`Command`.  It replaces the Java ``RunProcess`` class and its two
stream-pumping threads: asyncio drains the pipes for us, and writing straight
into the slice's ``.out``/``.err`` files means large outputs never sit in
memory.

Each process is started in its own session (``start_new_session=True``) so that
a stuck job can be killed as a *process group*.  Without that, killing an
``ssh`` client leaves the remote command running and its children orphaned
locally.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import time
from dataclasses import dataclass, field
from typing import List, Optional, Sequence

from .status import Status

#: Seconds to wait for a killed process group to die before sending SIGKILL.
KILL_GRACE = 3.0


@dataclass
class ProcessResult:
    """Outcome of one subprocess."""

    status: Status
    returncode: Optional[int] = None
    stdout: str = ""
    stderr: str = ""
    killed: bool = False
    message: str = ""
    duration: float = 0.0
    argv: Sequence[str] = field(default_factory=tuple)

    @property
    def ok(self) -> bool:
        return self.status is Status.FINISHED

    def error_text(self) -> str:
        """Best available explanation of a failure, for logging."""
        parts = [self.message.strip(), self.stderr.strip()]
        return "\n".join(p for p in parts if p)


class Command:
    """A single subprocess that can be awaited and killed from elsewhere."""

    def __init__(
        self,
        argv: Sequence[str],
        *,
        stdout_path: Optional[str] = None,
        stderr_path: Optional[str] = None,
        timeout: Optional[float] = None,
        label: str = "",
        cwd: Optional[str] = None,
        lifeline: bool = False,
    ) -> None:
        self.argv: List[str] = list(argv)
        self.stdout_path = stdout_path
        self.stderr_path = stderr_path
        #: ``None`` or a non-positive value means "wait forever".
        self.timeout = timeout if (timeout or 0) > 0 else None
        self.label = label or " ".join(self.argv[:3])
        self.cwd = cwd
        #: Hold stdin open for as long as the process runs, after sending one
        #: newline. The far side of an ssh connection can then read end-of-file
        #: as "the master has gone" (see ``nodes.tie_to_connection``).
        self.lifeline = lifeline

        self._proc: Optional[asyncio.subprocess.Process] = None
        self._kill_reason = ""
        self._killed = False

    # -- lifecycle ---------------------------------------------------------
    @property
    def pid(self) -> Optional[int]:
        return self._proc.pid if self._proc else None

    @property
    def is_running(self) -> bool:
        return self._proc is not None and self._proc.returncode is None

    async def run(self) -> ProcessResult:
        """Start the process, wait for it, and collect the result."""
        started = time.monotonic()
        out_handle = err_handle = None
        try:
            if self.stdout_path is not None:
                out_handle = open(self.stdout_path, "wb")
                err_handle = open(self.stderr_path or os.devnull, "wb")
                stdout_target, stderr_target = out_handle, err_handle
            else:
                stdout_target = stderr_target = asyncio.subprocess.PIPE

            try:
                self._proc = await asyncio.create_subprocess_exec(
                    *self.argv,
                    stdin=(
                        asyncio.subprocess.PIPE
                        if self.lifeline
                        else asyncio.subprocess.DEVNULL
                    ),
                    stdout=stdout_target,
                    stderr=stderr_target,
                    cwd=self.cwd,
                    start_new_session=True,
                )
            except (OSError, ValueError) as exc:
                # Could not even launch: missing binary, fork failure, EMFILE...
                return ProcessResult(
                    status=Status.FAILED_TO_RUN,
                    stderr=f"Failed to launch {self.label!r}: {exc}",
                    duration=time.monotonic() - started,
                    argv=tuple(self.argv),
                )

            if self.lifeline and self._proc.stdin is not None:
                self._proc.stdin.write(b"\n")

            stdout_text = stderr_text = ""
            timed_out = False
            try:
                if out_handle is None:
                    coro = self._proc.communicate()
                    if self.timeout:
                        raw_out, raw_err = await asyncio.wait_for(coro, self.timeout)
                    else:
                        raw_out, raw_err = await coro
                    stdout_text = (raw_out or b"").decode("utf-8", "replace")
                    stderr_text = (raw_err or b"").decode("utf-8", "replace")
                else:
                    if self.timeout:
                        await asyncio.wait_for(self._proc.wait(), self.timeout)
                    else:
                        await self._proc.wait()
            except asyncio.TimeoutError:
                timed_out = True
                self._kill_reason = (
                    f"Killed {self.label!r}: exceeded the {self.timeout:g}s time limit"
                )
                await self._terminate()
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(self._proc.wait(), KILL_GRACE)
            except asyncio.CancelledError:
                self._kill_reason = self._kill_reason or f"Cancelled {self.label!r}"
                await self._terminate()
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(self._proc.wait(), KILL_GRACE)
                raise

            returncode = self._proc.returncode
            duration = time.monotonic() - started
            killed = self._killed or timed_out
            if returncode == 0 and not killed:
                status = Status.FINISHED
            else:
                status = Status.FAILED
            return ProcessResult(
                status=status,
                returncode=returncode,
                stdout=stdout_text,
                stderr=stderr_text,
                killed=killed,
                message=self._kill_reason,
                duration=duration,
                argv=tuple(self.argv),
            )
        finally:
            for handle in (out_handle, err_handle):
                if handle is not None:
                    with contextlib.suppress(Exception):
                        handle.close()

    async def kill(self, reason: str = "") -> None:
        """Kill this process (and its group) from outside the awaiting task."""
        if not self.is_running:
            return
        self._killed = True
        self._kill_reason = reason or f"Killed {self.label!r}"
        await self._terminate()

    async def _terminate(self) -> None:
        proc = self._proc
        if proc is None or proc.returncode is not None:
            return
        self._killed = True
        for sig in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(os.getpgid(proc.pid), sig)
            except (ProcessLookupError, PermissionError, OSError):
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
                return
            try:
                await asyncio.wait_for(asyncio.shield(proc.wait()), KILL_GRACE)
                return
            except (asyncio.TimeoutError, asyncio.CancelledError):
                continue


async def run_capture(
    argv: Sequence[str],
    timeout: Optional[float] = None,
    label: str = "",
) -> ProcessResult:
    """Run ``argv`` and capture stdout/stderr in memory."""
    return await Command(argv, timeout=timeout, label=label).run()


async def run_all(
    commands: Sequence[Command],
) -> List[ProcessResult]:
    """Run commands concurrently and return their results in order."""
    return list(await asyncio.gather(*(command.run() for command in commands)))
