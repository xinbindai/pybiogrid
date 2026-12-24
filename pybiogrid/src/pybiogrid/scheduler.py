"""The scheduling engine.

One asyncio task per *running slice*, created by a central dispatch loop.  The
dispatch loop is where node choice happens, which is what makes the assignment
strategy pluggable: the loop offers the assigner every node that is enabled and
has a free slot, and the assigner names the winner.

Compared with the Java design (one OS thread per core per node, all spinning),
a 500-slot cluster costs 500 coroutines and one event loop here.
"""

from __future__ import annotations

import asyncio
import contextlib
import shlex
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Set

from . import assigners as assigner_module
from .assigners import Assigner
from .cluster import Reporter, push_slice
from .config import RunConfig
from .nodes import ComputingNode, tie_to_connection
from .process import Command
from .progress import ProgressMeter, format_duration
from .slices import Slice, SliceManager
from .status import Status

EXIT_OK = 0
EXIT_NO_NODES = 1
EXIT_FAILED_SLICE = 2
EXIT_PARTIAL = 3


@dataclass
class ActiveJob:
    """A slice that is executing right now."""

    slice: Slice
    node: ComputingNode
    command: Optional[Command]
    started: float


@dataclass
class RunResult:
    """What the engine reports back to the CLI."""

    exit_code: int = EXIT_OK
    total: int = 0
    finished: int = 0
    failed: int = 0
    elapsed: float = 0.0
    per_node: Dict[str, int] = field(default_factory=dict)
    failed_slice_ids: List[int] = field(default_factory=list)


class Engine:
    """Runs every slice on the cluster until all of them reach a final state."""

    def __init__(
        self,
        config: RunConfig,
        nodes: Sequence[ComputingNode],
        slice_manager: SliceManager,
        assigner: Assigner,
        reporter: Optional[Reporter] = None,
    ) -> None:
        self.config = config
        self.nodes = list(nodes)
        self.sm = slice_manager
        self.assigner = assigner
        self.reporter = reporter or Reporter(config.quiet, config.verbose)
        self.meter = ProgressMeter(slice_manager, self.nodes, config.quiet)
        self._active: Dict[int, ActiveJob] = {}
        self._tasks: Set[asyncio.Task] = set()
        self._blocked_since: Optional[float] = None

    # -- public API --------------------------------------------------------
    async def run(self) -> RunResult:
        config = self.config
        self.assigner.prepare(self.nodes, self.sm.total)
        started = time.monotonic()
        exit_code = EXIT_OK

        watchdog = asyncio.create_task(self._watchdog(), name="biogrid-watchdog")
        ticker = asyncio.create_task(self._progress_loop(), name="biogrid-progress")

        try:
            while self.sm.has_ready() or self.sm.has_running():
                if config.exit_on_failed_slice and self.sm.has_failed():
                    self.reporter.warn(
                        "ERROR: a computing slice failed and --exit-on-failed-slice "
                        "is set; aborting."
                    )
                    exit_code = EXIT_FAILED_SLICE
                    break
                if not any(node.enabled for node in self.nodes):
                    self.reporter.warn("ERROR: all computing nodes are disabled; aborting.")
                    exit_code = EXIT_NO_NODES
                    break

                dispatched = self._dispatch()
                self._guard_against_stall(dispatched)
                # Yield: with work dispatched, let the new tasks start; otherwise
                # sleep so an idle loop does not spin the CPU.
                await asyncio.sleep(0 if dispatched else config.poll_interval)
        finally:
            for task in (watchdog, ticker):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            if exit_code == EXIT_OK:
                if self._tasks:
                    await asyncio.gather(*self._tasks, return_exceptions=True)
            else:
                await self._abort_running()

        self.meter.tick(force=True)
        failed = self.sm.failed_slices()
        if exit_code == EXIT_OK and failed:
            exit_code = EXIT_PARTIAL

        return RunResult(
            exit_code=exit_code,
            total=self.sm.total,
            finished=self.sm.finished_count,
            failed=len(failed),
            elapsed=time.monotonic() - started,
            per_node={node.label: node.assigned for node in self.nodes},
            failed_slice_ids=[s.id for s in failed],
        )

    # -- dispatch ----------------------------------------------------------
    def _dispatch(self, force: bool = False) -> int:
        """Fill every free slot the assigner is willing to fill.

        ``force`` ignores the assigner's fairness rules; it is only used by the
        stall guard below.
        """
        launched = 0
        while True:
            candidates = assigner_module.candidates(self.nodes)
            if not candidates:
                break
            node = candidates[0] if force else self.assigner.select(candidates)
            if node is None:
                break
            slice_ = self._claim_slice(node)
            if slice_ is None:
                break
            node.acquire()
            task = asyncio.create_task(
                self._run_slice(node, slice_), name=f"slice-{slice_.id}"
            )
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
            launched += 1
        return launched

    def _guard_against_stall(self, dispatched: int) -> None:
        """Keep the run alive when the assigner refuses to place work.

        ``even`` deliberately returns ``None`` while it waits for a lagging node
        -- that is how it keeps slice counts equal.  But a node that hangs (or
        is simply much slower than the rest) would otherwise hold the whole
        cluster hostage: nothing finishes, so the stuck-job watchdog never gets
        the statistics it needs, and the run wedges.

        So fairness is best-effort: if free slots and ready slices coexist with
        a blocked assigner for longer than ``--assign-stall-grace`` -- or
        immediately, if nothing at all is running -- we place work anyway.
        Liveness beats an even histogram.
        """
        if dispatched or not self.sm.has_ready():
            self._blocked_since = None
            return
        if not assigner_module.candidates(self.nodes):
            self._blocked_since = None  # genuinely at capacity, not blocked
            return

        now = time.monotonic()
        if self._blocked_since is None:
            self._blocked_since = now
            return
        # Nothing running means nothing will ever free a slot: act at once.
        grace = self.config.assign_stall_grace if self.sm.has_running() else 0.0
        if now - self._blocked_since < grace:
            return

        self._blocked_since = None
        if self._dispatch(force=True):
            self.reporter.warn(
                f"! {self.assigner.name!r} held the cluster idle for "
                f"{grace:.0f}s waiting on a lagging node; relaxing the fairness "
                "cap for this dispatch to keep the run moving."
            )

    def _claim_slice(self, node: ComputingNode) -> Optional[Slice]:
        if self.sm.group_mode:
            claimed = self.sm.take_ready(node.group_id, len(self.nodes))
            if claimed is not None:
                return claimed
        return self.sm.take_ready()

    # -- execution ---------------------------------------------------------
    async def _run_slice(self, node: ComputingNode, slice_: Slice) -> None:
        config = self.config
        slice_.assigned_host = node.label
        started = time.monotonic()
        slice_.started_at = started
        job = ActiveJob(slice=slice_, node=node, command=None, started=started)
        self._active[slice_.id] = job

        try:
            remote_path, push = await push_slice(node, slice_.path, config)
            if not push.ok:
                self._handle_infrastructure_failure(
                    node, slice_, f"could not copy slice to node: {push.error_text()}"
                )
                return

            command = self._build_command(node, slice_, remote_path)
            job.command = command
            result = await command.run()
            elapsed = time.monotonic() - started

            if result.status is Status.FINISHED:
                self.sm.release(slice_, Status.FINISHED, elapsed)
                node.release(ok=True)
                self.reporter.detail(
                    f"  {slice_} finished on {node.label} in {format_duration(elapsed)}"
                )
            elif result.status is Status.FAILED_TO_RUN:
                self._handle_infrastructure_failure(
                    node, slice_, f"could not launch the command: {result.error_text()}"
                )
            else:
                self._handle_command_failure(node, slice_, result.error_text(), result.killed)
        except asyncio.CancelledError:
            self.sm.release(slice_, Status.READY)
            node.release(ok=True)
            raise
        except Exception as exc:  # pragma: no cover - defensive
            self._handle_infrastructure_failure(node, slice_, f"unexpected error: {exc!r}")
        finally:
            self._active.pop(slice_.id, None)

    def _build_command(
        self, node: ComputingNode, slice_: Slice, remote_path: str
    ) -> Command:
        argv = self.config.render_command(remote_path)
        label = f"{slice_}@{node.label}"
        if node.is_local:
            return Command(
                argv,
                stdout_path=slice_.output_path,
                stderr_path=slice_.error_path,
                timeout=self.config.slice_timeout,
                label=label,
            )
        remote = " ".join(shlex.quote(token) for token in argv)
        # Clean the slice file up on the node, unless it is the master's own.
        cleanup = "" if node.shared_fs else f"rm -f {shlex.quote(remote_path)}"
        remote = tie_to_connection(remote, cleanup)
        return Command(
            [*node.ssh_prefix(), remote],
            stdout_path=slice_.output_path,
            stderr_path=slice_.error_path,
            timeout=self.config.slice_timeout,
            label=label,
            lifeline=True,
        )

    # -- failure handling --------------------------------------------------
    def _handle_infrastructure_failure(
        self, node: ComputingNode, slice_: Slice, message: str
    ) -> None:
        """The node (not the data) is at fault: recycle the slice, blame the node."""
        self.sm.release(slice_, Status.READY)
        node.release(ok=False)
        self.reporter.warn(f"  ! {slice_} on {node.label}: {message}")
        limit = self.config.node_failure_limit
        if limit > 0 and node.consecutive_failures >= limit and node.enabled:
            node.disable(f"{node.consecutive_failures} consecutive failures")
            self.reporter.warn(f"  ! {node.label} disabled: {node.disabled_reason}")

    def _handle_command_failure(
        self, node: ComputingNode, slice_: Slice, message: str, killed: bool
    ) -> None:
        """The command exited non-zero (or was killed): count it against the slice."""
        # A node is not blamed for a command's exit code, so its failure streak
        # is reset -- otherwise a job that always exits 1 would disable the cluster.
        node.release(ok=not killed)
        slice_.failed_times += 1
        budget = self.config.max_failed_times
        reason = "killed" if killed else "exited non-zero"
        if budget > 0 and slice_.failed_times >= budget:
            self.sm.release(slice_, Status.FAILED)
            self.reporter.warn(
                f"  ! {slice_} {reason} on {node.label} "
                f"({slice_.failed_times}/{budget} attempts); giving up. {message}".rstrip()
            )
        else:
            self.sm.release(slice_, Status.READY)
            self.reporter.warn(
                f"  ! {slice_} {reason} on {node.label} "
                f"(attempt {slice_.failed_times}); requeued. {message}".rstrip()
            )

    async def _abort_running(self) -> None:
        for job in list(self._active.values()):
            if job.command is not None:
                await job.command.kill("aborting run")
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

    # -- background loops --------------------------------------------------
    async def _watchdog(self) -> None:
        """Kill slices that run far longer than the average finished slice."""
        config = self.config
        if config.stuck_factor <= 0:
            return
        while True:
            await asyncio.sleep(config.stuck_check_interval)
            threshold_count = max(config.stuck_min_finished, int(self.sm.total * 0.1))
            if self.sm.finished_count <= threshold_count:
                continue
            average = self.sm.average_runtime
            if average <= 0:
                continue
            limit = average * config.stuck_factor
            now = time.monotonic()
            for job in list(self._active.values()):
                elapsed = now - job.started
                if elapsed <= limit or job.command is None:
                    continue
                await job.command.kill(
                    f"Killed {job.slice} on {job.node.label}: ran {elapsed:.0f}s, "
                    f"over the {limit:.0f}s limit "
                    f"({config.stuck_factor:g}x the {average:.1f}s average)"
                )

    async def _progress_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.progress_interval)
            self.meter.tick()


async def run_engine(
    config: RunConfig,
    nodes: Sequence[ComputingNode],
    slice_manager: SliceManager,
    assigner: Assigner,
    reporter: Optional[Reporter] = None,
) -> RunResult:
    """Convenience wrapper used by the CLI and the tests."""
    engine = Engine(config, nodes, slice_manager, assigner, reporter)
    return await engine.run()
