"""Makes every layer's readiness visible before a single test runs.

The motivating bug: ``pytest tests`` printed "11 skipped" and nothing else, so
it was impossible to tell that the thirteen SSH integration tests had been
dropped from collection entirely. A test suite that can silently not exist is
worse than no test suite, because it reads as a pass.
"""

from __future__ import annotations

import importlib.util
import os
import shutil
from pathlib import Path


def _integration_status() -> str:
    blockers = []
    if importlib.util.find_spec("pybiogrid") is None:
        blockers.append("pybiogrid not importable")
    for binary in ("sshd", "ssh", "rsync", "ssh-keygen"):
        if shutil.which(binary) is None and not Path(f"/usr/sbin/{binary}").exists():
            blockers.append(f"no {binary}")
    if os.geteuid() != 0:
        blockers.append("not root")
    return "READY" if not blockers else "SKIP (" + ", ".join(blockers) + ")"


def _multihost_status() -> str:
    nodes = os.environ.get("PYBIOGRID_NODES", "")
    if not nodes:
        return "SKIP (PYBIOGRID_NODES unset)"
    if not Path(nodes).exists():
        return f"SKIP (PYBIOGRID_NODES={nodes} does not exist)"
    chaos = "on" if os.environ.get("PYBIOGRID_ALLOW_CHAOS") == "1" else "off"
    return f"READY ({Path(nodes).name}, chaos {chaos})"


def pytest_report_header(config):
    return [
        "pybiogrid test layers:",
        f"  2. ssh lab      (tests/integration) : {_integration_status()}",
        f"  3. real cluster (tests/multihost)   : {_multihost_status()}",
        "  layer 1 (unit tests) lives in the package repo, not here",
    ]


def pytest_terminal_summary(terminalreporter, exitstatus, config):
    """Say plainly when a run proved nothing."""
    stats = terminalreporter.stats
    passed = len(stats.get("passed", []))
    failed = len(stats.get("failed", [])) + len(stats.get("error", []))
    if passed == 0 and failed == 0:
        terminalreporter.write_sep(
            "=",
            "NOTHING RAN - no SSH behaviour was verified by this run",
            red=True,
            bold=True,
        )
        terminalreporter.write_line(
            "  See the layer status at the top for why, and TESTING.md for how "
            "to bring each layer up."
        )
