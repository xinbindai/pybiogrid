"""Run configuration and node-list parsing.

Two file formats are accepted for the node list:

* the legacy ``node.ini`` text format from the Java tool -- one node per line,
  ``host cores [ssh-options]``, ``#`` comments allowed::

      # host            cores   ssh options
      node1.lab.local   0
      xdai@node2        0.5     -p 2222
      localhost         4

* YAML or JSON (detected by extension or by content), which can also carry
  defaults for the CLI options::

      nodes:
        - host: node1.lab.local
          cores: 0            # 0 = autodetect, 0<x<1 = fraction, >=1 = exact
        - host: node2
          user: xdai
          cores: 0.5
          ssh_options: ["-p", "2222"]
      options:
        assign: even
        slice_factor: 20
        sync_mode: rsync
"""

from __future__ import annotations

import json
import os
import shlex
import tempfile
import uuid
from dataclasses import dataclass, field, fields
from typing import Any, Dict, List, Optional, Sequence

from .nodes import NodeSpec

try:  # pragma: no cover - optional dependency
    import yaml
except ImportError:  # pragma: no cover
    yaml = None  # type: ignore[assignment]


class ConfigError(Exception):
    """Raised for malformed configuration input."""


@dataclass
class RunConfig:
    """Everything one biogrid run needs to know."""

    # -- work to do --------------------------------------------------------
    command: str = ""
    """Command template run on each node, e.g. ``/opt/bin/blast.sh {slice} 10``."""

    slice_arg_index: int = 1
    """1-based position of the input file in ``command`` when no ``{slice}``
    placeholder is present (the Java ``-p`` option)."""

    placeholder: str = "{slice}"
    """Token replaced by the slice path; takes precedence over the index."""

    input_override: str = ""
    """Explicit path of the file to split (``--input``).  Required when the
    command uses the placeholder, because then no argument position identifies
    the input."""

    # -- splitting ---------------------------------------------------------
    split_by: str = "line"
    json_path: str = ""
    json_indent: Optional[int] = None
    slice_factor: int = 20
    min_slice_size: int = 1
    slice_order: str = "size-desc"
    group_mode: bool = False

    # -- assignment --------------------------------------------------------
    assign: str = "even"
    assign_seed: Optional[int] = None
    assign_max_skew: int = 1
    """For ``--assign even``: how far a node may run ahead of the least-loaded
    node in slice count.  1 keeps counts exactly even; 0 removes the cap."""

    assign_stall_grace: float = 60.0
    """Seconds the scheduler tolerates an idle-but-fair cluster before it
    relaxes the fairness cap so the run can make progress."""

    # -- cluster -----------------------------------------------------------
    nodes_file: str = ""
    node_factor: float = 1.0
    force_remote: bool = False
    """Use ssh for every node, even one that resolves to this machine (nodes
    with ``transport: local`` excepted)."""
    ssh_options: List[str] = field(default_factory=list)
    ssh_timeout: float = 30.0
    """Timeout for the short control commands: nproc, mkdir, rsync setup."""

    slice_timeout: Optional[float] = None
    """Hard per-slice timeout in seconds; ``None`` means no hard limit."""

    # -- data staging ------------------------------------------------------
    sync_dirs: List[str] = field(default_factory=list)
    sync_mode: str = "rsync"
    """``rsync`` (push directories to every node), ``nfs`` (workdir and data are
    already shared, skip all copying) or ``none``."""
    allow_file_sync: bool = False
    rsync_timeout: float = 1800.0

    # -- resilience --------------------------------------------------------
    max_failed_times: int = 3
    """Retries per slice before it is given up on; ``0`` means retry forever."""
    node_failure_limit: int = 3
    """Consecutive infrastructure failures before a node is disabled."""
    exit_on_failed_slice: bool = False
    stuck_factor: float = 50.0
    """Kill a running slice once it exceeds this multiple of the average
    finished-slice runtime; ``0`` disables the watchdog."""
    stuck_check_interval: float = 10.0
    stuck_min_finished: int = 5

    # -- output ------------------------------------------------------------
    workdir: str = ""
    keep_workdir: bool = False
    output_path: str = ""
    error_path: str = ""
    print_stdout: bool = False
    separator: Optional[str] = None

    # -- runtime -----------------------------------------------------------
    poll_interval: float = 0.05
    progress_interval: float = 5.0
    quiet: bool = False
    verbose: bool = False

    def __post_init__(self) -> None:
        if not self.workdir:
            self.workdir = default_workdir()

    # -- derived -----------------------------------------------------------
    @property
    def uses_placeholder(self) -> bool:
        return bool(self.placeholder) and self.placeholder in self.command

    def command_tokens(self) -> List[str]:
        try:
            return shlex.split(self.command)
        except ValueError as exc:
            raise ConfigError(f"Cannot parse command {self.command!r}: {exc}") from None

    def input_path(self) -> str:
        """The file that gets split.

        Either given explicitly with ``--input``, or -- in the Java-compatible
        style -- read out of the command template at ``--slice-arg-index``.
        """
        if self.input_override:
            return self.input_override
        if self.uses_placeholder:
            raise ConfigError(
                f"The command uses the {self.placeholder} placeholder, so pass the "
                "file to split with --input."
            )
        tokens = self.command_tokens()
        index = self.slice_arg_index
        if index < 0 or index >= len(tokens):
            raise ConfigError(
                f"--slice-arg-index {index} is out of range for command "
                f"{self.command!r} ({len(tokens)} token(s)). Use --input, or point "
                "the index at the input file (token 0 is the program itself)."
            )
        return tokens[index]

    def render_command(self, slice_path: str) -> List[str]:
        """The argv for one slice, with the input file swapped for the slice."""
        tokens = self.command_tokens()
        if self.uses_placeholder:
            return [token.replace(self.placeholder, slice_path) for token in tokens]
        rendered = list(tokens)
        index = self.slice_arg_index
        if index < 0 or index >= len(rendered):
            raise ConfigError(
                f"--slice-arg-index {index} is out of range for command {self.command!r}"
            )
        rendered[index] = slice_path
        return rendered

    def resolved_output_paths(self) -> tuple[str, str]:
        base = self.output_path or (self.input_path() + ".out")
        err = self.error_path or (base + ".err")
        return base, err

    # -- serialization -----------------------------------------------------
    def apply(self, options: Dict[str, Any]) -> "RunConfig":
        """Overlay a dict of options (from a config file) onto this config."""
        known = {f.name for f in fields(self)}
        for key, value in options.items():
            normalized = key.replace("-", "_")
            if normalized not in known:
                raise ConfigError(f"Unknown option {key!r} in config file")
            setattr(self, normalized, value)
        return self


def default_workdir() -> str:
    """A private per-run scratch directory under the system temp dir."""
    base = os.path.join(tempfile.gettempdir(), f"biogrid_{os.getuid()}")
    return os.path.join(base, uuid.uuid4().hex)


# ---------------------------------------------------------------------------
# node list parsing
# ---------------------------------------------------------------------------

def parse_ini_nodes(text: str) -> List[NodeSpec]:
    """Parse the legacy ``node.ini`` format."""
    specs: List[NodeSpec] = []
    for lineno, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        # A third column (tab-separated in the Java version) holds ssh options.
        parts = line.split("\t") if "\t" in line else line.split(None, 2)
        parts = [p.strip() for p in parts if p.strip()]
        if len(parts) == 1:
            parts = line.split(None, 2)
        if len(parts) < 2:
            raise ConfigError(
                f"{lineno}: expected 'host cores [ssh options]', got {raw!r}"
            )
        host_field, cores_field = parts[0], parts[1]
        ssh_options = shlex.split(parts[2]) if len(parts) > 2 else []
        try:
            cores = float(cores_field)
        except ValueError:
            raise ConfigError(
                f"{lineno}: invalid core count {cores_field!r} for host {host_field!r}"
            ) from None
        user, host = NodeSpec.parse_host(host_field)
        specs.append(NodeSpec(host=host, cores=cores, user=user, ssh_options=ssh_options))
    return specs


def _spec_from_mapping(item: Dict[str, Any]) -> NodeSpec:
    host_field = str(item.get("host") or item.get("hostname") or "").strip()
    if not host_field:
        raise ConfigError(f"Node entry is missing 'host': {item!r}")
    user, host = NodeSpec.parse_host(host_field)
    user = item.get("user") or user
    ssh_options = item.get("ssh_options", item.get("ssh-options", []))
    if isinstance(ssh_options, str):
        ssh_options = shlex.split(ssh_options)
    try:
        cores = float(item.get("cores", item.get("slots", 0)))
    except (TypeError, ValueError):
        raise ConfigError(f"Invalid 'cores' for node {host!r}: {item!r}") from None
    transport = str(item.get("transport") or "auto").lower()
    if transport not in {"auto", "ssh", "local"}:
        raise ConfigError(
            f"Invalid transport {transport!r} for node {host!r}; "
            "use auto, ssh or local"
        )
    workdir = item.get("workdir")
    return NodeSpec(
        host=host,
        cores=cores,
        user=user,
        ssh_options=list(ssh_options),
        transport=transport,
        workdir=str(workdir) if workdir else None,
    )


def parse_structured_nodes(document: Any) -> tuple[List[NodeSpec], Dict[str, Any]]:
    """Parse a YAML/JSON node document; returns ``(specs, options)``."""
    options: Dict[str, Any] = {}
    if isinstance(document, dict):
        options = dict(document.get("options") or document.get("defaults") or {})
        entries = document.get("nodes")
        if entries is None:
            raise ConfigError("Config file has no 'nodes' key")
    else:
        entries = document
    if not isinstance(entries, list):
        raise ConfigError("'nodes' must be a list")

    specs: List[NodeSpec] = []
    for entry in entries:
        if isinstance(entry, str):
            specs.extend(parse_ini_nodes(entry))
        elif isinstance(entry, dict):
            specs.append(_spec_from_mapping(entry))
        else:
            raise ConfigError(f"Unsupported node entry: {entry!r}")
    return specs, options


def load_node_specs(path: str) -> tuple[List[NodeSpec], Dict[str, Any]]:
    """Load nodes (and optional embedded options) from ``path``."""
    if not os.path.exists(path):
        raise ConfigError(f"Node config file not found: {path}")
    with open(path, "r", encoding="utf-8") as handle:
        text = handle.read()

    extension = os.path.splitext(path)[1].lower()
    if extension in {".json"}:
        return parse_structured_nodes(json.loads(text))
    if extension in {".yaml", ".yml"}:
        if yaml is None:
            raise ConfigError(
                "PyYAML is not installed; use a JSON config or `pip install pyyaml`"
            )
        return parse_structured_nodes(yaml.safe_load(text))

    stripped = text.lstrip()
    if stripped.startswith("{") or stripped.startswith("["):
        return parse_structured_nodes(json.loads(text))
    return parse_ini_nodes(text), {}


def localhost_spec(cores: float = 0.0) -> NodeSpec:
    """The implicit single-node cluster used when no node file is given."""
    return NodeSpec(host="localhost", cores=cores)


def resolve_specs(config: RunConfig) -> List[NodeSpec]:
    """Node specs for this run, falling back to localhost."""
    if not config.nodes_file:
        return [localhost_spec()]
    specs, options = load_node_specs(config.nodes_file)
    if options:
        # CLI flags win, so only fill in what the user did not set explicitly.
        defaults = RunConfig()
        for key, value in options.items():
            normalized = key.replace("-", "_")
            if hasattr(config, normalized) and getattr(config, normalized) == getattr(
                defaults, normalized, object()
            ):
                setattr(config, normalized, value)
    if not specs:
        raise ConfigError(f"No usable nodes in {config.nodes_file}")
    return specs


def merge_ssh_options(
    global_options: Sequence[str], node_options: Sequence[str]
) -> List[str]:
    """Per-node options are appended so they override the global ones."""
    from .nodes import DEFAULT_SSH_OPTIONS

    return [*DEFAULT_SSH_OPTIONS, *global_options, *node_options]
