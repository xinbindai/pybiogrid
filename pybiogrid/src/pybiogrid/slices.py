"""Slice bookkeeping: one :class:`Slice` per chunk of input, managed by
:class:`SliceManager`.

The manager is *not* thread-safe by design -- everything runs on one asyncio
event loop, so state transitions happen between ``await`` points and no locking
is required.  Keep it that way: if you ever move a mutation into a thread, add
a lock.
"""

from __future__ import annotations

import os
import re
import shutil
import sys
from dataclasses import dataclass
from typing import IO, Iterable, List, Optional, Sequence

from .status import Status

OUTPUT_SUFFIX = ".out"
ERROR_SUFFIX = ".err"

_GROUP_RE = re.compile(r"^[#>]\s*groupID\s*=\s*([0-9]+)")


@dataclass
class Slice:
    """One unit of work: an input chunk plus where its output lands."""

    id: int
    path: str
    size: int
    status: Status = Status.READY
    failed_times: int = 0
    group_id: Optional[int] = None
    #: Host that most recently ran (or is running) this slice -- for reporting.
    assigned_host: Optional[str] = None
    started_at: float = 0.0
    duration: float = 0.0

    @property
    def output_path(self) -> str:
        return self.path + OUTPUT_SUFFIX

    @property
    def error_path(self) -> str:
        return self.path + ERROR_SUFFIX

    def __str__(self) -> str:  # pragma: no cover - cosmetic
        return f"slice#{self.id}"


class SliceManager:
    """Owns the slice list and the aggregate progress statistics."""

    def __init__(
        self,
        slices: Sequence[Slice],
        *,
        order: str = "size-desc",
        group_mode: bool = False,
    ) -> None:
        if not slices:
            raise ValueError("SliceManager needs at least one slice")
        self.slices: List[Slice] = list(slices)
        self.group_mode = group_mode
        self.order = order
        # Dispatch order. "size-desc" puts the big slices first so the long
        # pole starts early; "id" keeps input order (handy for reproducibility).
        if order == "size-desc":
            self._dispatch_order: List[Slice] = sorted(
                self.slices, key=lambda s: (-s.size, s.id)
            )
        elif order == "id":
            self._dispatch_order = sorted(self.slices, key=lambda s: s.id)
        else:
            raise ValueError(f"Unknown slice order {order!r} (use size-desc or id)")

        self.finished_count = 0
        self.total_runtime = 0.0

    # -- queries -----------------------------------------------------------
    @property
    def total(self) -> int:
        return len(self.slices)

    @property
    def average_runtime(self) -> float:
        """Mean wall-clock seconds of the slices that have finished so far."""
        if self.finished_count == 0:
            return 0.0
        return self.total_runtime / self.finished_count

    @property
    def progress(self) -> float:
        """Fraction of slices that reached a terminal state (0.0 - 1.0)."""
        done = sum(
            1
            for s in self.slices
            if s.status in (Status.FINISHED, Status.SKIPPED, Status.FAILED)
        )
        return done / self.total

    def count(self, status: Status) -> int:
        return sum(1 for s in self.slices if s.status is status)

    def has_ready(self) -> bool:
        return any(s.status is Status.READY for s in self.slices)

    def has_running(self) -> bool:
        return any(s.status is Status.RUNNING for s in self.slices)

    def has_failed(self) -> bool:
        return any(s.status in (Status.FAILED, Status.SKIPPED) for s in self.slices)

    def failed_slices(self) -> List[Slice]:
        return [s for s in self.slices if s.status in (Status.FAILED, Status.SKIPPED)]

    # -- dispatch ----------------------------------------------------------
    def take_ready(self, group_id: Optional[int] = None, group_modulus: int = 0) -> Optional[Slice]:
        """Claim the next READY slice, marking it RUNNING.

        When ``group_id`` is given (group mode), only slices whose
        ``group_id % group_modulus`` matches are considered; the caller decides
        whether to fall back to an unrestricted claim.
        """
        for candidate in self._dispatch_order:
            if candidate.status is not Status.READY:
                continue
            if group_id is not None and group_modulus > 0:
                own = candidate.group_id if candidate.group_id is not None else candidate.id
                if own % group_modulus != group_id:
                    continue
            candidate.status = Status.RUNNING
            return candidate
        return None

    def release(self, slice_: Slice, status: Status, runtime: float = 0.0) -> None:
        """Return a slice to the pool with its new status."""
        slice_.status = status
        if status is Status.FINISHED:
            slice_.duration = runtime
            self.finished_count += 1
            self.total_runtime += runtime

    # -- output ------------------------------------------------------------
    def merge(
        self,
        out: IO[bytes],
        err: IO[bytes],
        separator: Optional[bytes] = None,
    ) -> List[Slice]:
        """Concatenate every slice's stdout/stderr in slice-id order.

        Output of slices that never succeeded is skipped (their stderr is still
        merged, so the failure is visible).  Returns the skipped slices.
        """
        skipped: List[Slice] = []
        for slice_ in sorted(self.slices, key=lambda s: s.id):
            if os.path.exists(slice_.error_path):
                if separator:
                    err.write(separator)
                with open(slice_.error_path, "rb") as handle:
                    shutil.copyfileobj(handle, err, 65536)

            if slice_.status is not Status.FINISHED:
                skipped.append(slice_)
                continue
            if not os.path.exists(slice_.output_path):
                skipped.append(slice_)
                continue
            if separator:
                out.write(separator)
            with open(slice_.output_path, "rb") as handle:
                shutil.copyfileobj(handle, out, 65536)
        return skipped

    def merge_to_files(
        self,
        output_path: str,
        error_path: str,
        separator: Optional[bytes] = None,
    ) -> List[Slice]:
        with open(output_path, "wb") as out, open(error_path, "wb") as err:
            return self.merge(out, err, separator)

    def merge_to_stdout(self, separator: Optional[bytes] = None) -> List[Slice]:
        return self.merge(sys.stdout.buffer, sys.stderr.buffer, separator)


def build_slices(paths: Iterable[str], group_mode: bool = False) -> List[Slice]:
    """Wrap slice file paths (in order) into :class:`Slice` objects."""
    result: List[Slice] = []
    for index, path in enumerate(paths):
        size = os.path.getsize(path)
        group_id: Optional[int] = None
        if group_mode:
            group_id = read_group_id(path)
        result.append(Slice(id=index, path=path, size=size, group_id=group_id))
    return result


def read_group_id(path: str) -> Optional[int]:
    """Read a ``#groupID=<n>`` marker from the first line of a slice file."""
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            first = handle.readline()
    except OSError:
        return None
    match = _GROUP_RE.match(first.strip())
    return int(match.group(1)) if match else None
