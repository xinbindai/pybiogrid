"""End-to-end scheduler tests. These really do fork processes."""

from __future__ import annotations

import io
import time
from collections import Counter

from pybiogrid import scheduler as scheduler_module
from pybiogrid.assigners import get_assigner
from pybiogrid.process import ProcessResult
from pybiogrid.scheduler import (
    EXIT_FAILED_SLICE,
    EXIT_NO_NODES,
    EXIT_OK,
    EXIT_PARTIAL,
    Engine,
)
from pybiogrid.slices import SliceManager, build_slices
from pybiogrid.splitters import get_splitter
from pybiogrid.status import Status
from conftest import write_script


def prepare(config, numbers_file, workdir, slice_size=10, splitter="line", order="id"):
    paths = get_splitter(splitter).split(numbers_file, workdir, "slice_", slice_size)
    return SliceManager(build_slices(paths), order=order)


async def run(config, nodes, manager, assign="even"):
    engine = Engine(config, nodes, manager, get_assigner(assign))
    result = await engine.run()
    return engine, result


async def test_full_local_run_produces_merged_output(
    base_config, local_nodes, numbers_file, workdir, echo_script, tmp_path
):
    base_config.command = f"{echo_script} PLACEHOLDER"
    base_config.slice_arg_index = 1
    manager = prepare(base_config, numbers_file, workdir, slice_size=10)
    assert manager.total == 10

    engine, result = await run(base_config, local_nodes, manager)

    assert result.exit_code == EXIT_OK
    assert result.finished == 10 and result.failed == 0
    assert all(s.status is Status.FINISHED for s in manager.slices)

    out, err = io.BytesIO(), io.BytesIO()
    manager.merge(out, err)
    lines = out.getvalue().decode().splitlines()
    # Every input line appears exactly once, in the original order.
    assert lines == [f"out:{i}" for i in range(1, 101)]
    assert err.getvalue().decode().count("done ") == 10


async def test_even_assignment_across_nodes(
    base_config, local_nodes, numbers_file, workdir, echo_script
):
    """The headline guarantee: every node ends the run with the same number of
    slices, even though they have 1, 2 and 4 slots."""
    base_config.command = f"{echo_script} PLACEHOLDER"
    manager = prepare(base_config, numbers_file, workdir, slice_size=5)  # 20 slices
    _, result = await run(base_config, local_nodes, manager, assign="even")

    counts = Counter(result.per_node)
    assert sum(counts.values()) == 20
    assert max(counts.values()) - min(counts.values()) <= 1, counts


async def test_balanced_assignment_uses_the_whole_cluster(
    base_config, local_nodes, numbers_file, workdir, echo_script
):
    """The other side of the trade-off: no idling, so counts follow capacity."""
    base_config.command = f"{echo_script} PLACEHOLDER"
    manager = prepare(base_config, numbers_file, workdir, slice_size=5)
    _, result = await run(base_config, local_nodes, manager, assign="balanced")

    assert sum(result.per_node.values()) == 20
    assert result.per_node["gamma"] >= result.per_node["alpha"]


async def test_weighted_assignment_favours_bigger_nodes(
    base_config, local_nodes, numbers_file, workdir, echo_script
):
    base_config.command = f"{echo_script} PLACEHOLDER"
    manager = prepare(base_config, numbers_file, workdir, slice_size=5)
    _, result = await run(base_config, local_nodes, manager, assign="weighted")
    assert result.per_node["gamma"] > result.per_node["alpha"]


async def test_concurrency_never_exceeds_node_slots(
    base_config, local_nodes, numbers_file, workdir, tmp_path
):
    """Each slice records the peak parallelism it observed; a node with N slots
    must never have more than N of its slices in flight."""
    counter_dir = tmp_path / "live"
    counter_dir.mkdir()
    script = write_script(
        tmp_path / "slow.sh",
        f"""\
        #!/usr/bin/env bash
        set -euo pipefail
        marker="{counter_dir}/$$"
        touch "$marker"
        sleep 0.2
        ls "{counter_dir}" | wc -l
        rm -f "$marker"
        """,
    )
    base_config.command = f"{script} PLACEHOLDER"
    manager = prepare(base_config, numbers_file, workdir, slice_size=5)

    _, result = await run(base_config, local_nodes, manager)
    assert result.exit_code == EXIT_OK

    peaks = []
    for slice_ in manager.slices:
        peaks.append(int(open(slice_.output_path).read().strip()))
    total_slots = sum(node.slots for node in local_nodes)
    assert max(peaks) <= total_slots, f"observed {max(peaks)} > {total_slots} slots"
    # ...and the run really was parallel, not accidentally serialized.
    assert max(peaks) > 1


async def test_flaky_slice_is_retried_and_succeeds(
    base_config, numbers_file, workdir, local_nodes, tmp_path
):
    state = tmp_path / "attempts"
    state.mkdir()
    script = write_script(
        tmp_path / "flaky.sh",
        f"""\
        #!/usr/bin/env bash
        set -euo pipefail
        name=$(basename "$1")
        marker="{state}/$name"
        if [ ! -f "$marker" ]; then
            touch "$marker"
            echo "transient failure for $name" >&2
            exit 3
        fi
        cat "$1"
        """,
    )
    base_config.command = f"{script} PLACEHOLDER"
    base_config.max_failed_times = 3
    manager = prepare(base_config, numbers_file, workdir, slice_size=25)  # 4 slices

    _, result = await run(base_config, local_nodes, manager)

    assert result.exit_code == EXIT_OK
    assert result.finished == 4
    assert all(s.failed_times == 1 for s in manager.slices)


async def test_slice_gives_up_after_max_retries(
    base_config, numbers_file, workdir, local_nodes, tmp_path
):
    script = write_script(
        tmp_path / "always_fails.sh",
        """\
        #!/usr/bin/env bash
        echo "boom" >&2
        exit 1
        """,
    )
    base_config.command = f"{script} PLACEHOLDER"
    base_config.max_failed_times = 2
    manager = prepare(base_config, numbers_file, workdir, slice_size=50)  # 2 slices

    _, result = await run(base_config, local_nodes, manager)

    assert result.exit_code == EXIT_PARTIAL
    assert result.failed == 2
    assert sorted(result.failed_slice_ids) == [0, 1]
    assert all(s.failed_times == 2 for s in manager.slices)
    # A command's exit code must not disable the nodes that ran it.
    assert all(node.enabled for node in local_nodes)


async def test_exit_on_failed_slice_aborts_early(
    base_config, numbers_file, workdir, local_nodes, tmp_path
):
    script = write_script(
        tmp_path / "fail_first.sh",
        """\
        #!/usr/bin/env bash
        if grep -qx "1" "$1"; then echo bad >&2; exit 1; fi
        sleep 0.4
        cat "$1"
        """,
    )
    base_config.command = f"{script} PLACEHOLDER"
    base_config.max_failed_times = 1
    base_config.exit_on_failed_slice = True
    manager = prepare(base_config, numbers_file, workdir, slice_size=5, order="id")

    _, result = await run(base_config, local_nodes, manager)

    assert result.exit_code == EXIT_FAILED_SLICE
    assert result.finished < manager.total  # we stopped instead of finishing


async def test_stuck_slice_is_killed_by_the_watchdog(
    base_config, numbers_file, workdir, local_nodes, tmp_path
):
    script = write_script(
        tmp_path / "one_hangs.sh",
        """\
        #!/usr/bin/env bash
        if grep -qx "1" "$1"; then sleep 60; fi
        cat "$1"
        """,
    )
    base_config.command = f"{script} PLACEHOLDER"
    base_config.max_failed_times = 1          # killed once -> give up
    base_config.stuck_factor = 20.0
    base_config.stuck_check_interval = 0.2
    # Only start policing once most slices are done, so the average runtime the
    # watchdog compares against is meaningful.
    base_config.stuck_min_finished = 15
    # A hung node holds the fairness cap down; relax it quickly so the rest of
    # the cluster keeps working (and the watchdog gets its statistics).
    base_config.assign_stall_grace = 0.5
    manager = prepare(base_config, numbers_file, workdir, slice_size=5, order="id")

    started = time.monotonic()
    _, result = await run(base_config, local_nodes, manager)
    elapsed = time.monotonic() - started

    assert elapsed < 30, "the watchdog did not kill the hung slice"
    assert result.exit_code == EXIT_PARTIAL
    assert result.failed_slice_ids == [0]
    assert result.finished == manager.total - 1


async def test_node_is_disabled_after_repeated_infrastructure_failures(
    base_config, local_nodes, numbers_file, workdir, echo_script, monkeypatch
):
    """Slice transfer failures are the node's fault, not the data's: the slice
    is requeued and the node is taken out after too many in a row."""

    async def flaky_push(node, slice_path, config):
        if node.host == "beta":
            return slice_path, ProcessResult(
                status=Status.FAILED, returncode=1, stderr="ssh: connection refused"
            )
        return slice_path, ProcessResult(status=Status.FINISHED, returncode=0)

    monkeypatch.setattr(scheduler_module, "push_slice", flaky_push)
    for node in local_nodes:
        node.is_local = False  # force the remote code path...
        node.shared_fs = True  # ...without a real rsync or remote cleanup
    # Stand in for ssh: run the "remote" command string locally.
    monkeypatch.setattr(
        type(local_nodes[0]), "ssh_prefix", lambda self: ["bash", "-c"], raising=True
    )

    base_config.command = f"{echo_script} PLACEHOLDER"
    base_config.node_failure_limit = 3
    manager = prepare(base_config, numbers_file, workdir, slice_size=10)

    _, result = await run(base_config, local_nodes, manager)

    beta = next(n for n in local_nodes if n.host == "beta")
    assert not beta.enabled
    assert "consecutive failures" in beta.disabled_reason
    assert result.exit_code == EXIT_OK
    assert result.finished == manager.total


async def test_run_aborts_when_every_node_is_disabled(
    base_config, local_nodes, numbers_file, workdir, echo_script
):
    base_config.command = f"{echo_script} PLACEHOLDER"
    manager = prepare(base_config, numbers_file, workdir, slice_size=25)
    for node in local_nodes:
        node.disable("test")

    _, result = await run(base_config, local_nodes, manager)
    assert result.exit_code == EXIT_NO_NODES
    assert result.finished == 0


async def test_json_slices_flow_through_the_engine(
    base_config, local_nodes, json_file, workdir, tmp_path
):
    script = write_script(
        tmp_path / "sum.sh",
        """\
        #!/usr/bin/env bash
        python3 -c "import json,sys; print(sum(r['value'] for r in json.load(open(sys.argv[1]))))" "$1"
        """,
    )
    base_config.command = f"{script} PLACEHOLDER"
    paths = get_splitter("json", json_path="data.records").split(
        json_file, workdir, "slice_", 10
    )
    manager = SliceManager(build_slices(paths), order="id")
    assert manager.total == 4

    _, result = await run(base_config, local_nodes, manager)
    assert result.exit_code == EXIT_OK

    out, err = io.BytesIO(), io.BytesIO()
    manager.merge(out, err)
    totals = [int(line) for line in out.getvalue().decode().split()]
    # values are 2,4,...,80 -> the four chunk sums must add up to the whole
    assert sum(totals) == sum(i * 2 for i in range(1, 41))
