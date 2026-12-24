"""Forcing ssh to this machine, and the guards that make doing so safe."""

from __future__ import annotations

import os
import shlex

import pytest

from pybiogrid import cluster as cluster_module
from pybiogrid.cli import build_parser, config_from_args
from pybiogrid.cluster import Reporter, build_cluster, prepare_workdirs, sync_data
from pybiogrid.config import ConfigError, RunConfig, parse_structured_nodes
from pybiogrid.nodes import ComputingNode, NodeSpec
from pybiogrid.process import ProcessResult
from pybiogrid.status import Status

QUIET = Reporter(quiet=True)


def ssh_node(workdir, port="2201"):
    return ComputingNode(
        host="127.0.0.1", user="grid", slots=1, workdir=str(workdir),
        ssh_options=["-p", port],
    )


@pytest.fixture
def fake_remote(monkeypatch):
    """Stand in for the far side; ``inode`` is what its ``ls -di`` reports."""

    class Remote:
        inode = "1"
        ok = True
        calls = []

    remote = Remote()
    remote.calls = []

    class FakeCommand:
        def __init__(self, argv, **kwargs):
            self.argv = list(argv)

        async def run(self):
            remote.calls.append(self.argv)
            if self.argv[-1].startswith("ls "):
                if not remote.ok:
                    return ProcessResult(status=Status.FAILED, returncode=2)
                path = shlex.split(self.argv[-1])[-1]
                return ProcessResult(
                    status=Status.FINISHED, returncode=0,
                    stdout=f"{remote.inode} {path}\n",
                )
            return ProcessResult(status=Status.FINISHED, returncode=0)

    monkeypatch.setattr(cluster_module, "Command", FakeCommand)
    return remote


# -- choosing the transport --------------------------------------------------

@pytest.mark.parametrize(
    "host, transport, force_remote, expected_local",
    [
        ("127.0.0.1", "auto", False, True),
        ("127.0.0.1", "ssh", False, False),
        ("127.0.0.1", "auto", True, False),
        ("127.0.0.1", "local", True, True),
        ("192.0.2.1", "local", False, True),
        ("192.0.2.1", "auto", False, False),
    ],
)
async def test_transport_decides_whether_ssh_is_used(
    host, transport, force_remote, expected_local, tmp_path
):
    config = RunConfig(workdir=str(tmp_path), force_remote=force_remote)
    spec = NodeSpec(host=host, cores=1, transport=transport)
    [node] = await build_cluster([spec], config, QUIET)
    assert node.is_local is expected_local


async def test_per_node_workdir_overrides_the_global_one(tmp_path):
    config = RunConfig(workdir=str(tmp_path))
    specs = [NodeSpec(host="localhost", cores=1, workdir="/scratch/a"),
             NodeSpec(host="localhost", cores=1)]
    nodes = await build_cluster(specs, config, QUIET)
    assert [n.workdir for n in nodes] == ["/scratch/a", str(tmp_path)]


def test_structured_config_reads_transport_and_workdir():
    [spec, plain], _ = parse_structured_nodes(
        [{"host": "a", "transport": "SSH", "workdir": "/w"}, {"host": "b"}]
    )
    assert (spec.transport, spec.workdir) == ("ssh", "/w")
    assert (plain.transport, plain.workdir) == ("auto", None)


def test_unknown_transport_is_rejected():
    with pytest.raises(ConfigError, match="use auto, ssh or local"):
        parse_structured_nodes([{"host": "a", "transport": "telnet"}])


def test_new_cli_flags_reach_the_config():
    args = build_parser().parse_args(
        ["--force-remote", "--stuck-min-finished", "8", "cmd in"]
    )
    config = config_from_args(args)
    assert config.force_remote and config.stuck_min_finished == 8


# -- labels ------------------------------------------------------------------

@pytest.mark.parametrize(
    "options, label",
    [
        ([], "grid@h"),
        (["-i", "key", "-p", "2201"], "grid@h:2201"),
        (["-p2201"], "grid@h:2201"),
        (["-p", "1", "-p", "2"], "grid@h:1"),  # as ssh itself resolves it
        (["-p"], "grid@h"),
    ],
)
def test_label_includes_the_ssh_port(options, label):
    node = ComputingNode(host="h", user="grid", slots=1, workdir="/w", ssh_options=options)
    assert node.label == label


# -- self-overwrite guards ---------------------------------------------------

async def test_ssh_node_sharing_the_masters_workdir_is_refused(tmp_path, fake_remote):
    fake_remote.inode = str(os.stat(tmp_path).st_ino)
    with pytest.raises(ConfigError, match="master's own files"):
        await prepare_workdirs([ssh_node(tmp_path)], RunConfig(workdir=str(tmp_path)), QUIET)


async def test_container_with_the_same_workdir_path_is_accepted(tmp_path, fake_remote):
    """Same address and same path, but a different filesystem: not a clash."""
    node = ssh_node(tmp_path)
    await prepare_workdirs([node], RunConfig(workdir=str(tmp_path)), QUIET)
    assert node.enabled


async def test_node_is_disabled_when_the_workdir_cannot_be_checked(tmp_path, fake_remote):
    fake_remote.ok = False
    with pytest.raises(ConfigError, match="any node"):
        await prepare_workdirs([ssh_node(tmp_path)], RunConfig(workdir=str(tmp_path)), QUIET)


async def test_sync_dir_is_never_copied_onto_itself(tmp_path, fake_remote, capsys):
    fake_remote.inode = str(os.stat(tmp_path).st_ino)
    node = ssh_node("/w")
    await sync_data([node], RunConfig(sync_dirs=[str(tmp_path)]), QUIET)
    assert not [argv for argv in fake_remote.calls if argv[0] == "rsync"]
    assert "skipping sync" in capsys.readouterr().err
    assert node.enabled


@pytest.mark.parametrize("already_there", [True, False])
async def test_sync_dir_still_reaches_a_container(tmp_path, fake_remote, already_there):
    fake_remote.ok = already_there
    await sync_data([ssh_node("/w")], RunConfig(sync_dirs=[str(tmp_path)]), QUIET)
    assert [argv for argv in fake_remote.calls if argv[0] == "rsync"]
