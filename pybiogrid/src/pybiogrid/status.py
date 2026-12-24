"""Status codes shared across the package.

Mirrors ``org.xdai.biogrid.Status`` from the Java implementation, but as a
proper :class:`enum.Enum` so that mistakes surface early.
"""

from __future__ import annotations

import enum


class Status(enum.Enum):
    """Lifecycle state of a slice, a worker slot or a subprocess."""

    READY = "ready"
    """Ready to be dispatched (slice) or ready to accept work (slot)."""

    RUNNING = "running"
    """Currently being analyzed / executing."""

    FINISHED = "finished"
    """Completed successfully (exit code 0)."""

    FAILED = "failed"
    """Ran, but ended with a non-zero exit code or was killed."""

    FAILED_TO_RUN = "failed_to_run"
    """The subprocess could never be launched (OS error, missing binary, ...).

    This is distinct from :attr:`FAILED`: the slice data is presumed fine, so
    the slice is always recycled rather than counted against its retry budget.
    """

    SKIPPED = "skipped"
    """Permanently given up on after exhausting the retry budget."""


#: Statuses that mean "this slice will never produce output".
TERMINAL_BAD = frozenset({Status.FAILED, Status.SKIPPED})
