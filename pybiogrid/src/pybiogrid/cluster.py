"""Cluster bring-up: resolve node capacity, create work directories, stage data.

All of the per-node setup runs concurrently -- with 40 nodes in a config file
the Java version's serial ``nproc`` probes alone cost tens of seconds.
"""

from __future__ import annotations

import asyncio
import os
import shlex
import shutil
import sys
from typing import List, Optional, Sequence

from .config import ConfigError, RunConfig, merge_ssh_options
from .nodes import ComputingNode, NodeSpec, is_local_host
from .process import Command, ProcessResult, run_capture
from .status import Status

#: rsync flags used when pushing shared directories to the nodes.
RSYNC_DIR_FLAGS = ("-rlpz", "--delete", "--exclude", "tmp", "--exclude", "/usr")
#: rsync flags used when pushing a single slice file.
RSYNC_FILE_FLAGS = ("-az",)


class Reporter:
    """Minimal stderr logger; the CLI passes a configured instance around."""

    def __init__(self, quiet: bool = False, verbose: bool = False) -> None:
        self.quiet = quiet
        self.verbose = verbose

    def info(self, message: str = "") -> None:
        if not self.quiet:
            print(message, file=sys.stderr, flush=True)

    def detail(self, message: str) -> None:
        if self.verbose and not self.quiet:
            print(message, file=sys.stderr, flush=True)

    def warn(self, message: str) -> None:
        print(message, file=sys.stderr, flush=True)


async def detect_cores(node_host: str, user: Optional[str], ssh_options: Sequence[str],
                       is_local: bool, timeout: float) -> int:
    """Ask a host how many CPU cores it has."""
    if is_local:
        return os.cpu_count() or 1
    target = f"{user}@{node_host}" if user else node_host
    result = await run_capture(
        ["ssh", *ssh_options, target, "nproc"],
        timeout=timeout,
        label=f"nproc@{target}",
    )
    if not result.ok:
        return 0
    digits = "".join(ch for ch in result.stdout if ch.isdigit())
    return int(digits) if digits else 0


def resolve_is_local(spec: NodeSpec, config: RunConfig) -> bool:
    """Whether this node runs as local subprocesses rather than over ssh."""
    if spec.transport == "local":
        return True
    if spec.transport == "ssh" or config.force_remote:
        return False
    return is_local_host(spec.host)


async def is_masters_own_path(
    node: ComputingNode, remote_path: str, master_path: str, config: RunConfig
) -> Optional[bool]:
    """Is ``remote_path``, seen over ssh, the very same file as ``master_path``?

    Only possible for an ssh node on this machine.  A loopback address alone does
    not prove that -- a container or VM behind a forwarded port has one too -- so
    compare inodes rather than addresses.  ``None`` means the node could not say.
    """
    if not is_local_host(node.host):
        return False
    result = await Command(
        node.wrap(f"ls -diL {shlex.quote(remote_path)}"),
        timeout=config.ssh_timeout,
        label=f"ls@{node.label}",
    ).run()
    fields = result.stdout.split()
    if not result.ok or not fields:
        return None
    return fields[0] == str(os.stat(master_path).st_ino)


async def build_cluster(
    specs: Sequence[NodeSpec],
    config: RunConfig,
    reporter: Optional[Reporter] = None,
) -> List[ComputingNode]:
    """Turn node specs into live :class:`ComputingNode` objects.

    ``cores`` in the spec is interpreted exactly as in the Java tool:
    ``>= 1`` is a literal slot count, ``0`` means "detect and use everything",
    and a fraction means "detect and use that share".  ``--node-factor`` then
    scales every node, which is the knob for "leave some headroom everywhere".
    """
    reporter = reporter or Reporter()
    shared_fs = config.sync_mode == "nfs"

    async def resolve(index: int, spec: NodeSpec) -> Optional[ComputingNode]:
        is_local = resolve_is_local(spec, config)
        ssh_options = merge_ssh_options(config.ssh_options, spec.ssh_options)

        if spec.cores >= 1:
            base = int(spec.cores)
        else:
            detected = await detect_cores(
                spec.host, spec.user, ssh_options, is_local, config.ssh_timeout
            )
            if detected <= 0:
                reporter.warn(
                    f"  ! could not detect cores on {spec.host}; skipping this node"
                )
                return None
            base = detected if spec.cores <= 0 else int(spec.cores * detected + 0.5)

        slots = int(base * config.node_factor)
        if slots < 1:
            reporter.warn(
                f"  ! {spec.host} resolves to {slots} slots "
                f"(cores={spec.cores}, factor={config.node_factor}); skipping"
            )
            return None

        return ComputingNode(
            host=spec.host,
            slots=slots,
            workdir=spec.workdir or config.workdir,
            user=spec.user,
            ssh_options=ssh_options,
            group_id=index,
            is_local=is_local,
            shared_fs=shared_fs,
        )

    resolved = await asyncio.gather(
        *(resolve(index, spec) for index, spec in enumerate(specs))
    )
    nodes = [node for node in resolved if node is not None]
    if not nodes:
        raise ConfigError("No usable computing nodes; check your node configuration.")

    # Renumber group ids so they stay contiguous after skips.
    for index, node in enumerate(nodes):
        node.group_id = index

    summary = ", ".join(f"{node.label}:{node.slots}" for node in nodes)
    reporter.info(
        f"Cluster: {len(nodes)} node(s), {sum(n.slots for n in nodes)} slots [{summary}]"
    )
    return nodes


async def prepare_workdirs(
    nodes: Sequence[ComputingNode],
    config: RunConfig,
    reporter: Optional[Reporter] = None,
) -> None:
    """Create the run's working directory on the master and on every node."""
    reporter = reporter or Reporter()
    os.makedirs(config.workdir, exist_ok=True)

    if config.sync_mode == "nfs":
        reporter.detail("NFS mode: the working directory is shared, skipping remote mkdir")
        return

    async def make(node: ComputingNode) -> None:
        if node.is_local:
            os.makedirs(node.workdir, exist_ok=True)
            return
        result = await Command(
            node.wrap(node.make_workdir_command()),
            timeout=config.ssh_timeout,
            label=f"mkdir@{node.label}",
        ).run()
        if not result.ok:
            node.disable(f"could not create {node.workdir}: {result.error_text()}")
            reporter.warn(f"  ! {node.label} disabled: {node.disabled_reason}")
            return
        # Slices are deleted from the node after use; if the node's directory is
        # the master's own, that would delete the originals and break retries.
        shared = await is_masters_own_path(node, node.workdir, config.workdir, config)
        if shared is None:
            node.disable(f"could not verify that {node.workdir} is not the master's own")
            reporter.warn(f"  ! {node.label} disabled: {node.disabled_reason}")
        elif shared:
            clashes.append(node)

    clashes: List[ComputingNode] = []
    await asyncio.gather(*(make(node) for node in nodes))
    if clashes:
        raise ConfigError(
            f"Node {clashes[0].label} uses ssh to this machine but shares the "
            f"master's working directory ({config.workdir}); slice cleanup would "
            "delete the master's own files. Give the node its own 'workdir' in the "
            "node config, or set 'transport: local'."
        )
    if not any(node.enabled for node in nodes):
        raise ConfigError("Could not prepare a working directory on any node.")


async def sync_data(
    nodes: Sequence[ComputingNode],
    config: RunConfig,
    reporter: Optional[Reporter] = None,
) -> None:
    """Push ``--sync-dir`` paths to every remote node with rsync.

    In ``nfs`` mode this is a no-op: the directories are assumed to be visible
    on all nodes already, which is both faster and the only sane option when
    the payload is tens of gigabytes of reference data.
    """
    reporter = reporter or Reporter()
    if not config.sync_dirs:
        reporter.detail("No directories to sync")
        return
    if config.sync_mode in {"nfs", "none"}:
        reporter.info(f"Sync skipped (mode={config.sync_mode})")
        return

    paths: List[str] = []
    for raw in config.sync_dirs:
        path = raw if config.allow_file_sync else raw.rstrip("/") + "/"
        if not path.startswith("/"):
            raise ConfigError(f"--sync-dir {raw!r} must be an absolute path")
        if not os.path.exists(path.rstrip("/")):
            raise ConfigError(f"--sync-dir {raw!r} does not exist on the master node")
        paths.append(path)

    targets = [n for n in nodes if n.enabled and not n.is_local]
    if not targets:
        reporter.info("Sync skipped (all nodes are local)")
        return

    reporter.info(f"Syncing {len(paths)} path(s) to {len(targets)} node(s)...")

    async def sync_one(node: ComputingNode, path: str) -> tuple[ComputingNode, ProcessResult]:
        # None (cannot say) usually means the path does not exist there yet.
        if await is_masters_own_path(node, path, path, config):
            reporter.warn(
                f"  ! skipping sync of {path} to {node.label}: source and "
                "destination are the same path on this machine"
            )
            return node, ProcessResult(status=Status.FINISHED, returncode=0)
        remote_dir = path if path.endswith("/") else os.path.dirname(path) + "/"
        mkdir = (
            f"tmpname={shlex.quote(remote_dir)}; "
            'if [ -e "$tmpname" ] && [ ! -d "$tmpname" ]; then rm -f "$tmpname"; fi; '
            'if [ ! -e "$tmpname" ]; then mkdir -p "$tmpname"; fi'
        )
        setup = await Command(
            node.wrap(mkdir), timeout=config.ssh_timeout, label=f"mkdir@{node.label}"
        ).run()
        if not setup.ok:
            return node, setup
        argv = [
            "rsync",
            *RSYNC_DIR_FLAGS,
            "--timeout",
            str(int(config.rsync_timeout)),
            "-e",
            node.rsync_shell(),
            path,
            f"{node.target}:{path}",
        ]
        result = await Command(
            argv, timeout=config.rsync_timeout, label=f"rsync@{node.label}"
        ).run()
        return node, result

    jobs = [sync_one(node, path) for node in targets for path in paths]
    for node, result in await asyncio.gather(*jobs):
        if not result.ok and node.enabled:
            node.disable(f"sync failed: {result.error_text()}")
            reporter.warn(f"  ! {node.label} disabled: {node.disabled_reason}")

    if not any(node.enabled for node in nodes):
        raise ConfigError("Sync failed on every node; nothing left to compute on.")


async def push_slice(
    node: ComputingNode,
    slice_path: str,
    config: RunConfig,
) -> tuple[str, ProcessResult]:
    """Copy one slice file to ``node``; returns the path to use remotely.

    Local nodes and shared-filesystem (NFS) clusters use the master's path
    directly and copy nothing.
    """
    if node.is_local or node.shared_fs:
        return slice_path, ProcessResult(status=Status.FINISHED, returncode=0)

    remote_path = os.path.join(node.workdir, os.path.basename(slice_path))
    argv = [
        "rsync",
        *RSYNC_FILE_FLAGS,
        "-e",
        node.rsync_shell(),
        slice_path,
        f"{node.target}:{node.workdir}/",
    ]
    result = await Command(
        argv, timeout=config.rsync_timeout, label=f"push-slice@{node.label}"
    ).run()
    return remote_path, result


async def cleanup(
    nodes: Sequence[ComputingNode],
    config: RunConfig,
    reporter: Optional[Reporter] = None,
) -> None:
    """Remove the run's working directory from the nodes (and the master)."""
    reporter = reporter or Reporter()
    if config.sync_mode == "nfs":
        remote_nodes: Sequence[ComputingNode] = []
    else:
        remote_nodes = [n for n in nodes if not n.is_local]

    async def remove(node: ComputingNode) -> None:
        await Command(
            node.wrap(node.delete_workdir_command()),
            timeout=config.ssh_timeout,
            label=f"rm@{node.label}",
        ).run()

    if remote_nodes:
        await asyncio.gather(*(remove(node) for node in remote_nodes))

    shutil.rmtree(config.workdir, ignore_errors=True)
    reporter.detail(f"Removed working directory {config.workdir}")
