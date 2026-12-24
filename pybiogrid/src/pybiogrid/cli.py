"""Command-line interface.

    pybiogrid [options] "COMMAND ... INPUTFILE ... ARGS"

The command string is a template run once per slice, with the input file
replaced by that slice's file.  Which token is the input is decided either by
the ``{slice}`` placeholder (recommended, explicit) or by ``--slice-arg-index``.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import shlex
import sys
import time
from typing import List, Optional, Sequence

from . import __version__
from .assigners import describe_assigners, get_assigner
from .cluster import Reporter, build_cluster, cleanup, prepare_workdirs, sync_data
from .config import ConfigError, RunConfig, resolve_specs
from .nodes import ComputingNode
from .progress import format_duration
from .scheduler import EXIT_OK, EXIT_PARTIAL, Engine, RunResult
from .slices import SliceManager, build_slices
from .splitters import (
    SplitError,
    available_splitters,
    compute_slice_size,
    get_splitter,
)

EPILOG = """\
examples:
  # 8 lines at a time, locally, one process per core
  pybiogrid --split-by line "./analyze.sh /data/input.txt 10"

  # across a cluster, splitting a JSON array, even distribution
  pybiogrid -n nodes.yaml --split-by json --json-path data.records \\
            --assign even --sync-dir /opt/pipeline \\
            --input /data/records.json \\
            "/opt/pipeline/run.py --in {slice} --threads 4"

  # shared filesystem: no copying at all
  pybiogrid -n nodes.yaml --sync-mode nfs --workdir /nfs/scratch/run1 \\
            "/nfs/pipeline/run.py /nfs/data/input.json"

assignment strategies (--assign):
%(assigners)s
""" % {"assigners": describe_assigners()}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pybiogrid",
        description="Split an input file into slices and run a command over them "
        "on a pool of Linux hosts (SSH) or locally, then merge the results.",
        epilog=EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("command", nargs="?", help="command template to run per slice")
    parser.add_argument("--version", action="version", version=f"pybiogrid {__version__}")

    cluster = parser.add_argument_group("cluster")
    cluster.add_argument(
        "-n", "--nodes", dest="nodes_file", default="", metavar="FILE",
        help="node list: legacy node.ini text, or YAML/JSON (which may also carry "
             "an 'options:' block). Default: run on localhost only.",
    )
    cluster.add_argument(
        "--config", dest="nodes_file", metavar="FILE", help=argparse.SUPPRESS,
    )
    cluster.add_argument(
        "-r", "--node-factor", type=float, default=1.0, metavar="F",
        help="scale every node's slot count by F (default: 1.0)",
    )
    cluster.add_argument(
        "-P", "--ssh-options", default="", metavar="STR",
        help="extra ssh options for all nodes as one string. Because the value "
             "starts with a dash, attach it: -P'-p 2222 -i ~/.ssh/id_rsa' or "
             "--ssh-options='-p 2222'. Or use --ssh-option once per token.",
    )
    cluster.add_argument(
        "--ssh-option", action="append", default=[], metavar="TOK",
        help="a single ssh option token; repeat it "
             "(--ssh-option -p --ssh-option 2222)",
    )
    cluster.add_argument(
        "--ssh-timeout", type=float, default=30.0, metavar="SEC",
        help="timeout for control commands: nproc, mkdir (default: 30)",
    )

    cluster.add_argument(
        "--force-remote", action="store_true",
        help="use ssh for every node even if its hostname resolves to this "
             "machine, except nodes with 'transport: local' (default: such nodes "
             "run as local subprocesses)",
    )

    splitting = parser.add_argument_group("splitting")
    splitting.add_argument(
        "-I", "--input", dest="input_override", default="", metavar="FILE",
        help="the file to split; required when the command uses {slice}, "
             "otherwise taken from the command at --slice-arg-index",
    )
    splitting.add_argument(
        "-c", "--split-by", default="line", choices=sorted(available_splitters()),
        help="how to slice the input (default: line)",
    )
    splitting.add_argument(
        "--json-path", default="", metavar="A.B",
        help="dotted path to the array inside a JSON input (default: the root)",
    )
    splitting.add_argument(
        "--json-indent", type=int, default=None, metavar="N",
        help="indent slice JSON files with N spaces (default: compact)",
    )
    splitting.add_argument(
        "-f", "--slice-factor", type=int, default=20, metavar="N",
        help="aim for slots x N slices; bigger means smaller slices (default: 20)",
    )
    splitting.add_argument(
        "-m", "--min-slice-size", type=int, default=1, metavar="N",
        help="never put fewer than N elements in a slice (default: 1)",
    )
    splitting.add_argument(
        "--slice-order", default="size-desc", choices=("size-desc", "id"),
        help="dispatch order: biggest first, or input order (default: size-desc)",
    )
    splitting.add_argument(
        "-p", "--slice-arg-index", type=int, default=1, metavar="N",
        help="1-based token position of the input file in the command "
             "(default: 1; ignored when {slice} is used)",
    )
    splitting.add_argument(
        "--placeholder", default="{slice}", metavar="TOKEN",
        help="token in the command replaced by the slice path (default: {slice})",
    )
    splitting.add_argument(
        "-g", "--group-mode", action="store_true",
        help="honour '#groupID=<n>' on a slice's first line as node affinity",
    )

    scheduling = parser.add_argument_group("scheduling")
    scheduling.add_argument(
        "--assign", default="even", metavar="NAME",
        help="assignment strategy; see the list below (default: even)",
    )
    scheduling.add_argument(
        "--assign-max-skew", type=int, default=1, metavar="N",
        help="for --assign even: how many slices a node may run ahead of the "
             "least-loaded node. 1 = exactly even counts (big nodes may idle); "
             "higher trades fairness for utilization; 0 = unlimited (default: 1)",
    )
    scheduling.add_argument(
        "--assign-stall-grace", type=float, default=60.0, metavar="SEC",
        help="how long a fair-but-idle cluster is tolerated before the fairness "
             "cap is relaxed so the run can progress (default: 60)",
    )
    scheduling.add_argument(
        "--assign-seed", type=int, default=None, metavar="N",
        help="seed for the random assigner, for reproducible runs",
    )
    scheduling.add_argument(
        "-i", "--max-retries", type=int, default=3, metavar="N",
        help="attempts per slice before giving up; 0 = unlimited (default: 3)",
    )
    scheduling.add_argument(
        "--node-failure-limit", type=int, default=3, metavar="N",
        help="consecutive infrastructure failures before a node is disabled "
             "(default: 3, 0 = never)",
    )
    scheduling.add_argument(
        "-e", "--exit-on-failed-slice", action="store_true",
        help="abort the whole run as soon as one slice permanently fails",
    )
    scheduling.add_argument(
        "-u", "--stuck-factor", type=float, default=50.0, metavar="X",
        help="kill a slice running longer than X times the average finished slice "
             "(default: 50, 0 = never)",
    )
    scheduling.add_argument(
        "--stuck-min-finished", type=int, default=5, metavar="N",
        help="how many slices must finish before the stuck-job watchdog trusts "
             "the average runtime (default: 5)",
    )
    scheduling.add_argument(
        "--slice-timeout", type=float, default=None, metavar="SEC",
        help="hard per-slice timeout (default: none)",
    )

    staging = parser.add_argument_group("data staging")
    staging.add_argument(
        "-s", "--sync-dir", action="append", default=[], metavar="DIR",
        help="absolute directory pushed to every node before the run; repeatable, "
             "or ':'-separated like the Java tool",
    )
    staging.add_argument(
        "--sync-mode", default="rsync", choices=("rsync", "nfs", "none"),
        help="rsync: copy data and slices to nodes; nfs: everything is already "
             "shared, copy nothing; none: skip directory sync (default: rsync)",
    )
    staging.add_argument(
        "-a", "--allow-file-sync", action="store_true",
        help="allow --sync-dir to name single files rather than directories",
    )
    staging.add_argument(
        "--rsync-timeout", type=float, default=1800.0, metavar="SEC",
        help="timeout for each rsync (default: 1800)",
    )

    output = parser.add_argument_group("output")
    output.add_argument(
        "-t", "--workdir", default="", metavar="DIR",
        help="working directory for slices and per-slice output "
             "(default: a fresh directory under the system temp dir)",
    )
    output.add_argument(
        "-d", "--clean", action="store_true",
        help="delete the working directory when the run finishes",
    )
    output.add_argument(
        "-o", "--output", default="", metavar="FILE",
        help="merged stdout file (default: <input>.out)",
    )
    output.add_argument(
        "--error-output", default="", metavar="FILE",
        help="merged stderr file (default: <output>.err)",
    )
    output.add_argument(
        "-O", "--print", dest="print_stdout", action="store_true",
        help="write merged output to stdout/stderr instead of files",
    )
    output.add_argument(
        "--separator", default=None, metavar="STR",
        help="string written between slices in the merged output",
    )
    output.add_argument("-q", "--quiet", action="store_true", help="only report problems")
    output.add_argument("-v", "--verbose", action="store_true", help="log every slice")
    output.add_argument(
        "--dry-run", action="store_true",
        help="split the input and show the planned distribution, but run nothing "
             "and do not touch the nodes",
    )
    return parser


def config_from_args(args: argparse.Namespace) -> RunConfig:
    sync_dirs: List[str] = []
    for entry in args.sync_dir:
        sync_dirs.extend(part for part in entry.split(":") if part)

    return RunConfig(
        command=args.command or "",
        slice_arg_index=args.slice_arg_index,
        placeholder=args.placeholder,
        input_override=args.input_override,
        split_by=args.split_by,
        json_path=args.json_path,
        json_indent=args.json_indent,
        slice_factor=args.slice_factor,
        min_slice_size=args.min_slice_size,
        slice_order=args.slice_order,
        group_mode=args.group_mode,
        assign=args.assign,
        assign_seed=args.assign_seed,
        assign_max_skew=args.assign_max_skew,
        assign_stall_grace=args.assign_stall_grace,
        nodes_file=args.nodes_file,
        node_factor=args.node_factor,
        force_remote=args.force_remote,
        ssh_options=[*shlex.split(args.ssh_options), *args.ssh_option],
        ssh_timeout=args.ssh_timeout,
        slice_timeout=args.slice_timeout,
        sync_dirs=sync_dirs,
        sync_mode=args.sync_mode,
        allow_file_sync=args.allow_file_sync,
        rsync_timeout=args.rsync_timeout,
        max_failed_times=args.max_retries,
        node_failure_limit=args.node_failure_limit,
        exit_on_failed_slice=args.exit_on_failed_slice,
        stuck_factor=args.stuck_factor,
        stuck_min_finished=args.stuck_min_finished,
        workdir=args.workdir,
        keep_workdir=not args.clean,
        output_path=args.output,
        error_path=args.error_output,
        print_stdout=args.print_stdout,
        separator=args.separator,
        quiet=args.quiet,
        verbose=args.verbose,
    )


def simulate_distribution(
    nodes: Sequence[ComputingNode], total_slices: int, assigner
) -> dict:
    """Dry-run assignment: who would get how many slices, all else being equal."""
    from .assigners import candidates as ready_nodes

    assigner.prepare(nodes, total_slices)
    saved = [(node.running, node.assigned) for node in nodes]
    for node in nodes:
        node.running = node.assigned = 0

    remaining = total_slices
    plan: dict = {node.label: 0 for node in nodes}
    # Model of time: slices are assumed to take the same wall-clock time, so a
    # "wave" is one round of completions. When no node can be given work -- all
    # slots busy, or the fairness cap says wait -- we advance to the next wave.
    guard = total_slices * 10 + 100
    while remaining > 0 and guard > 0:
        guard -= 1
        available = ready_nodes(nodes)
        node = assigner.select(available) if available else None
        if node is None:
            if not any(n.running for n in nodes):
                break  # nothing running and nothing placeable: give up
            for n in nodes:
                n.running = 0
            continue
        node.acquire()
        plan[node.label] += 1
        remaining -= 1

    for node, (running, assigned) in zip(nodes, saved):
        node.running, node.assigned = running, assigned
    return plan


async def async_main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.command and not args.sync_dir:
        parser.print_help(sys.stderr)
        return 64

    config = config_from_args(args)
    reporter = Reporter(config.quiet, config.verbose)
    started = time.monotonic()

    try:
        specs = resolve_specs(config)
        assigner = get_assigner(
            config.assign,
            seed=config.assign_seed,
            max_skew=config.assign_max_skew,
        )

        reporter.info(f"Working directory: {config.workdir}")
        nodes = await build_cluster(specs, config, reporter)
        if args.dry_run:
            # A dry run must not touch the cluster: no remote mkdir, no rsync.
            # (Core counts are still probed when the config says "detect", since
            # the slice size depends on them.)
            os.makedirs(config.workdir, exist_ok=True)
        else:
            await prepare_workdirs(nodes, config, reporter)
            await sync_data(nodes, config, reporter)

        if not config.command:
            reporter.info("No command given; sync only. Done.")
            return EXIT_OK

        if config.sync_mode == "nfs" and not args.workdir:
            reporter.warn(
                "! --sync-mode nfs with a default temp working directory: pass "
                "--workdir on the shared filesystem, or nodes will not see the slices."
            )

        # -- split ---------------------------------------------------------
        input_path = config.input_path()
        splitter = get_splitter(
            config.split_by,
            json_path=config.json_path,
            json_indent=config.json_indent,
        )
        total_slots = sum(node.slots for node in nodes if node.enabled)
        element_count = splitter.count(input_path)
        if element_count == 0:
            raise SplitError(f"{input_path!r} contains nothing to split")
        slice_size = compute_slice_size(
            element_count, total_slots, config.slice_factor, config.min_slice_size
        )
        reporter.info(
            f"Splitting {input_path} by {config.split_by}: {element_count} element(s), "
            f"{slice_size} per slice"
        )
        slice_paths = splitter.split(
            input_path, config.workdir, "slice_", slice_size, config.min_slice_size
        )
        slices = build_slices(slice_paths, group_mode=config.group_mode)
        manager = SliceManager(
            slices, order=config.slice_order, group_mode=config.group_mode
        )
        reporter.info(
            f"{manager.total} slice(s) over {total_slots} slot(s) on "
            f"{len(nodes)} node(s); assignment: {config.assign}"
        )

        # -- dry run -------------------------------------------------------
        if args.dry_run:
            plan = simulate_distribution(nodes, manager.total, assigner)
            reporter.info("Dry run -- planned distribution:")
            for label, count in plan.items():
                reporter.info(f"  {label:<24} {count} slice(s)")
            example = config.render_command(slice_paths[0])
            reporter.info("Example command: " + " ".join(shlex.quote(t) for t in example))
            return EXIT_OK

        # -- run -----------------------------------------------------------
        engine = Engine(config, nodes, manager, assigner, reporter)
        result = await engine.run()

        # -- merge ---------------------------------------------------------
        separator = config.separator.encode() if config.separator else None
        if config.print_stdout:
            manager.merge_to_stdout(separator)
        else:
            out_path, err_path = config.resolved_output_paths()
            manager.merge_to_files(out_path, err_path, separator)
            reporter.info(f"Merged stdout -> {out_path}")
            reporter.info(f"Merged stderr -> {err_path}")

        report(reporter, engine, result, started)

        if not config.keep_workdir:
            await cleanup(nodes, config, reporter)
        else:
            reporter.info(f"Working directory kept: {config.workdir}")
        return result.exit_code

    except (ConfigError, SplitError, ValueError) as exc:
        reporter.warn(f"error: {exc}")
        return 64
    except OSError as exc:
        reporter.warn(f"error: {exc}")
        return 74
    except KeyboardInterrupt:  # pragma: no cover - interactive
        reporter.warn("interrupted")
        return 130


def report(reporter: Reporter, engine: Engine, result: RunResult, started: float) -> None:
    reporter.info("")
    reporter.info(engine.meter.summary())
    reporter.info(
        f"Slices: {result.finished}/{result.total} finished"
        + (f", {result.failed} failed ({result.failed_slice_ids})" if result.failed else "")
    )
    reporter.info(
        f"Wall clock: {format_duration(time.monotonic() - started)} "
        f"(compute {format_duration(result.elapsed)})"
    )
    if result.exit_code == EXIT_PARTIAL:
        reporter.warn(
            "warning: output of failed slices is excluded from the merged file; "
            "see the merged stderr for details."
        )


def main(argv: Optional[Sequence[str]] = None) -> int:
    try:
        return asyncio.run(async_main(argv))
    except KeyboardInterrupt:  # pragma: no cover - interactive
        return 130


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
