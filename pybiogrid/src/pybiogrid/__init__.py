"""pybiogrid -- distributed computing over SSH, on asyncio.

A Python re-implementation of BioGrid (https://github.com/xinbindai/biogrid):
split a large input into slices, run a command on each slice across a pool of
Linux hosts (over SSH, or locally as subprocesses), then merge the stdout and
stderr of every slice back into single files.

Differences from the Java original:

* one event loop instead of one OS thread per core per node;
* text **and JSON** inputs -- split by line, or by element of a JSON array;
* **pluggable assignment strategies** (default: even, capacity-aware
  round-robin) instead of a single shuffled-thread-list policy;
* NFS mode alongside rsync staging.
"""

from .assigners import (
    Assigner,
    available_assigners,
    get_assigner,
    register_assigner,
)
from .config import RunConfig
from .nodes import ComputingNode, NodeSpec
from .scheduler import Engine, RunResult, run_engine
from .slices import Slice, SliceManager, build_slices
from .splitters import (
    Splitter,
    available_splitters,
    compute_slice_size,
    get_splitter,
    register_splitter,
)
from .status import Status

__version__ = "0.1.0"

__all__ = [
    "Assigner",
    "ComputingNode",
    "Engine",
    "NodeSpec",
    "RunConfig",
    "RunResult",
    "Slice",
    "SliceManager",
    "Splitter",
    "Status",
    "available_assigners",
    "available_splitters",
    "build_slices",
    "compute_slice_size",
    "get_assigner",
    "get_splitter",
    "register_assigner",
    "register_splitter",
    "run_engine",
    "__version__",
]
