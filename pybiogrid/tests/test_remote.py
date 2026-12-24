"""The SSH/rsync paths, verified by inspecting the argv we would execute.

There is no ssh daemon in CI, so these tests assert the *shape* of the remote
commands rather than running them: quoting, the slice-cleanup trailer, the
rsync transport string, and the shortcuts taken for local and NFS clusters.
"""

from __future__ import annotations

import shlex

import pytest

from pybiogrid import cluster as cluster_module
from pybiogrid.assigners import get_assigner
from pybiogrid.cluster import push_slice
from pybiogrid.config import RunConfig
from pybiogrid.nodes import DEFAULT_SSH_OPTIONS, ComputingNode
from pybiogrid.process import ProcessResult
from pybiogrid.scheduler import Engine
from pybiogrid.slices import Slice, SliceManager
from pybiogrid.status import Status


def remote_node(**kwargs):
    defaults = dict(
        host="node1.lab",
        slots=4,
        workdir="/tmp/biogrid/run1",
        user="xdai",
        ssh_options=[*DEFAULT_SSH_OPTIONS, "-p", "2222"],
        is_local=False,
    )
    defaults.update(kwargs)
    return ComputingNode(**defaults)


def make_engine(config, node, slice_):
    manager = SliceManager([slice_])
    return Engine(config, [node], manager, get_assigner("even"))


@pytest.fixture
def slice_(tmp_path):
    path = tmp_path / "slice_0.slice.txt"
    path.write_text("1\n2\n", encoding="utf-8")
    return Slice(id=0, path=str(path), size=path.stat().st_size)


def test_remote_command_is_quoted_and_cleans_up(slice_):
    config = RunConfig(command="/opt/tool.sh INPUT 'two words'", slice_arg_index=1)
    node = remote_node()
    command = make_engine(config, node, slice_)._build_command(
        node, slice_, "/tmp/biogrid/run1/slice_0.slice.txt"
    )

    assert command.argv[0] == "ssh"
    assert "-p" in command.argv and "2222" in command.argv
    assert command.argv[-2] == "xdai@node1.lab"

    remote = command.argv[-1]
    # The argument with a space survives as one argument on the far side...
    assert "'two words'" in remote
    # ...the slice replaced the input placeholder...
    assert "/tmp/biogrid/run1/slice_0.slice.txt" in remote and "INPUT" not in remote
    # ...and the slice is deleted afterwards without losing the exit code.
    assert remote.endswith("exit $__rc")
    assert "rm -f /tmp/biogrid/run1/slice_0.slice.txt" in remote

    # Output still streams back to the master's per-slice files over the ssh pipe.
    assert command.stdout_path == slice_.output_path
    assert command.stderr_path == slice_.error_path


def test_shared_filesystem_skips_remote_cleanup(slice_):
    config = RunConfig(command="/opt/tool.sh INPUT", slice_arg_index=1)
    node = remote_node(shared_fs=True)
    command = make_engine(config, node, slice_)._build_command(node, slice_, slice_.path)
    assert "rm -f" not in command.argv[-1]


def test_local_node_runs_argv_directly(slice_):
    config = RunConfig(command="/opt/tool.sh INPUT 10", slice_arg_index=1)
    node = ComputingNode(host="localhost", slots=1, workdir="/tmp/w", is_local=True)
    command = make_engine(config, node, slice_)._build_command(node, slice_, slice_.path)
    assert command.argv == ["/opt/tool.sh", slice_.path, "10"]


async def test_push_slice_is_a_no_op_for_local_and_shared(slice_):
    config = RunConfig()
    local = ComputingNode(host="localhost", slots=1, workdir="/tmp/w", is_local=True)
    path, result = await push_slice(local, slice_.path, config)
    assert path == slice_.path and result.ok

    shared = remote_node(shared_fs=True)
    path, result = await push_slice(shared, slice_.path, config)
    assert path == slice_.path and result.ok


async def test_push_slice_builds_an_rsync_over_ssh(slice_, monkeypatch):
    seen = {}

    class FakeCommand:
        def __init__(self, argv, **kwargs):
            seen["argv"] = list(argv)
            seen["kwargs"] = kwargs

        async def run(self):
            return ProcessResult(status=Status.FINISHED, returncode=0)

    monkeypatch.setattr(cluster_module, "Command", FakeCommand)
    node = remote_node()
    config = RunConfig(rsync_timeout=900.0)

    remote_path, result = await push_slice(node, slice_.path, config)

    assert result.ok
    assert remote_path == "/tmp/biogrid/run1/" + slice_.path.rsplit("/", 1)[1]
    argv = seen["argv"]
    assert argv[0] == "rsync" and "-az" in argv
    transport = argv[argv.index("-e") + 1]
    assert shlex.split(transport)[0] == "ssh"
    assert "-p" in shlex.split(transport)
    assert argv[-2:] == [slice_.path, "xdai@node1.lab:/tmp/biogrid/run1/"]
    assert seen["kwargs"]["timeout"] == 900.0


def test_workdir_commands_are_quoted():
    node = remote_node(workdir="/tmp/dir with space")
    make = node.make_workdir_command()
    assert "'/tmp/dir with space'" in make
    assert node.wrap(make)[0] == "ssh"
    assert "'/tmp/dir with space'" in node.delete_workdir_command()


async def test_sync_data_skips_work_in_nfs_mode(monkeypatch, tmp_path):
    called = False

    class Boom:
        def __init__(self, *a, **k):
            nonlocal called
            called = True

        async def run(self):  # pragma: no cover - must not be reached
            raise AssertionError("nfs mode must not run any command")

    monkeypatch.setattr(cluster_module, "Command", Boom)
    config = RunConfig(sync_dirs=[str(tmp_path)], sync_mode="nfs")
    await cluster_module.sync_data([remote_node()], config, cluster_module.Reporter(quiet=True))
    assert not called


async def test_sync_data_rejects_relative_paths():
    from pybiogrid.config import ConfigError

    config = RunConfig(sync_dirs=["relative/path"], sync_mode="rsync")
    with pytest.raises(ConfigError, match="absolute path"):
        await cluster_module.sync_data(
            [remote_node()], config, cluster_module.Reporter(quiet=True)
        )
