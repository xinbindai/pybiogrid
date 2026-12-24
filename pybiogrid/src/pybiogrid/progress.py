"""Progress reporting."""

from __future__ import annotations

import sys
import time
from typing import Sequence

from .nodes import ComputingNode
from .slices import SliceManager
from .status import Status


class ProgressMeter:
    """Prints a one-line progress summary to stderr, at most once per tick."""

    def __init__(
        self,
        slice_manager: SliceManager,
        nodes: Sequence[ComputingNode],
        quiet: bool = False,
    ) -> None:
        self.sm = slice_manager
        self.nodes = nodes
        self.quiet = quiet
        self.started = time.monotonic()
        self._last_line = ""

    def render(self) -> str:
        sm = self.sm
        running = sm.count(Status.RUNNING)
        busy = sum(node.running for node in self.nodes)
        slots = sum(node.slots for node in self.nodes if node.enabled)
        elapsed = time.monotonic() - self.started
        eta = ""
        if sm.finished_count and sm.progress > 0:
            remaining = (elapsed / sm.progress) - elapsed
            eta = f"  eta {format_duration(remaining)}"
        return (
            f"[{sm.progress * 100:5.1f}%] "
            f"{sm.finished_count}/{sm.total} done, {running} running, "
            f"{sm.count(Status.READY)} queued, {len(sm.failed_slices())} failed | "
            f"slots {busy}/{slots} | {format_duration(elapsed)}{eta}"
        )

    def tick(self, force: bool = False) -> None:
        if self.quiet:
            return
        line = self.render()
        if line == self._last_line and not force:
            return
        self._last_line = line
        print(line, file=sys.stderr, flush=True)

    def summary(self) -> str:
        rows = ["Per-node distribution:"]
        width = max((len(node.label) for node in self.nodes), default=4)
        for node in self.nodes:
            state = "" if node.enabled else f"  (disabled: {node.disabled_reason})"
            rows.append(
                f"  {node.label:<{width}}  slots={node.slots:<3} "
                f"slices={node.assigned:<5} ok={node.completed:<5} "
                f"failed={node.failures}{state}"
            )
        return "\n".join(rows)


def format_duration(seconds: float) -> str:
    seconds = max(0.0, seconds)
    if seconds < 60:
        return f"{seconds:.1f}s"
    minutes, secs = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h{minutes:02d}m{secs:02d}s"
    return f"{minutes}m{secs:02d}s"
