from __future__ import annotations

import json

import pytest

from pybiogrid.config import (
    ConfigError,
    RunConfig,
    load_node_specs,
    parse_ini_nodes,
    resolve_specs,
)
from pybiogrid.nodes import ComputingNode, DEFAULT_SSH_OPTIONS


def test_parse_legacy_ini():
    specs = parse_ini_nodes(
        """
        # comment
        localhost           4
        node1.lab.local     0
        xdai@node2  0.5   -p 2222 -i /keys/id_rsa
        """
    )
    assert [(s.host, s.cores, s.user) for s in specs] == [
        ("localhost", 4.0, None),
        ("node1.lab.local", 0.0, None),
        ("node2", 0.5, "xdai"),
    ]
    assert specs[2].ssh_options == ["-p", "2222", "-i", "/keys/id_rsa"]


def test_ini_rejects_bad_core_count():
    with pytest.raises(ConfigError, match="invalid core count"):
        parse_ini_nodes("node1 many\n")


def test_ini_rejects_single_column():
    with pytest.raises(ConfigError, match="expected 'host cores"):
        parse_ini_nodes("node1\n")


def test_load_yaml_nodes_and_options(tmp_path):
    path = tmp_path / "nodes.yaml"
    path.write_text(
        """
        nodes:
          - host: alpha
            cores: 8
          - host: xdai@beta
            cores: 0.5
            ssh_options: "-p 2222"
        options:
          assign: weighted
          slice_factor: 5
        """,
        encoding="utf-8",
    )
    specs, options = load_node_specs(str(path))
    assert [s.host for s in specs] == ["alpha", "beta"]
    assert specs[1].user == "xdai"
    assert specs[1].ssh_options == ["-p", "2222"]
    assert options == {"assign": "weighted", "slice_factor": 5}


def test_load_json_nodes(tmp_path):
    path = tmp_path / "nodes.json"
    path.write_text(json.dumps([{"host": "alpha", "cores": 2}]), encoding="utf-8")
    specs, options = load_node_specs(str(path))
    assert specs[0].host == "alpha" and specs[0].cores == 2
    assert options == {}


def test_config_file_options_do_not_override_explicit_cli(tmp_path):
    path = tmp_path / "nodes.yaml"
    path.write_text(
        "nodes:\n  - host: alpha\n    cores: 1\noptions:\n  assign: weighted\n",
        encoding="utf-8",
    )
    # User asked for 'random' on the command line: the file must not win.
    config = RunConfig(nodes_file=str(path), assign="random")
    resolve_specs(config)
    assert config.assign == "random"

    # ...but an untouched option does come from the file.
    config = RunConfig(nodes_file=str(path))
    resolve_specs(config)
    assert config.assign == "weighted"


def test_missing_node_file():
    with pytest.raises(ConfigError, match="not found"):
        resolve_specs(RunConfig(nodes_file="/nonexistent/nodes.ini"))


def test_defaults_to_localhost():
    specs = resolve_specs(RunConfig())
    assert len(specs) == 1 and specs[0].host == "localhost"


def test_render_command_by_index():
    config = RunConfig(command="./run.sh /data/input.txt 10", slice_arg_index=1)
    assert config.input_path() == "/data/input.txt"
    assert config.render_command("/tmp/s0") == ["./run.sh", "/tmp/s0", "10"]


def test_render_command_with_placeholder():
    config = RunConfig(
        command="./run.py --in {slice} --threads 4",
        input_override="/data/input.json",
    )
    assert config.uses_placeholder
    assert config.input_path() == "/data/input.json"
    assert config.render_command("/tmp/s0.json") == [
        "./run.py", "--in", "/tmp/s0.json", "--threads", "4",
    ]


def test_placeholder_without_input_is_an_error():
    config = RunConfig(command="./run.py --in {slice}")
    with pytest.raises(ConfigError, match="--input"):
        config.input_path()


def test_slice_index_out_of_range():
    config = RunConfig(command="./run.sh", slice_arg_index=3)
    with pytest.raises(ConfigError, match="out of range"):
        config.input_path()


def test_quoted_arguments_survive():
    config = RunConfig(command="./run.sh /data/in.txt 'two words'", slice_arg_index=1)
    assert config.render_command("/tmp/s") == ["./run.sh", "/tmp/s", "two words"]


def test_output_paths_default_to_input():
    config = RunConfig(command="./run.sh /data/in.txt", slice_arg_index=1)
    assert config.resolved_output_paths() == ("/data/in.txt.out", "/data/in.txt.out.err")


def test_node_command_wrapping():
    node = ComputingNode(
        host="beta", slots=2, workdir="/tmp/wd", user="xdai",
        ssh_options=[*DEFAULT_SSH_OPTIONS, "-p", "2222"],
    )
    assert node.target == "xdai@beta"
    argv = node.wrap("echo hi")
    assert argv[0] == "ssh" and argv[-2:] == ["xdai@beta", "echo hi"]
    assert "-p" in argv and "2222" in argv
    assert node.rsync_shell().startswith("ssh ")

    local = ComputingNode(host="localhost", slots=1, workdir="/tmp/wd", is_local=True)
    assert local.wrap("echo hi") == ["bash", "-c", "echo hi"]


def test_node_capacity_accounting():
    node = ComputingNode(host="a", slots=2, workdir="/tmp", is_local=True)
    assert node.free_slots == 2
    node.acquire()
    node.acquire()
    assert node.free_slots == 0 and node.load == 1.0
    node.release(ok=True)
    assert node.free_slots == 1 and node.completed == 1
    node.release(ok=False)
    assert node.failures == 1 and node.consecutive_failures == 1
    node.disable("boom")
    assert node.free_slots == 0 and not node.enabled
