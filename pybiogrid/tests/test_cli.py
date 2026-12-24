"""CLI-level tests: these run the real entry point end to end on localhost."""

from __future__ import annotations

import os

import pytest

from pybiogrid.cli import async_main, build_parser, config_from_args
from conftest import write_script


@pytest.fixture
def worker(tmp_path):
    return write_script(
        tmp_path / "worker.sh",
        """\
        #!/usr/bin/env bash
        set -euo pipefail
        multiplier="${2:-1}"
        while read -r n; do
            [ -z "$n" ] && continue
            echo $(( n * multiplier ))
        done < "$1"
        """,
    )


async def test_end_to_end_line_mode(tmp_path, numbers_file, worker, workdir):
    out = tmp_path / "merged.out"
    code = await async_main([
        "--workdir", workdir,
        "--split-by", "line",
        "--slice-factor", "4",
        "--output", str(out),
        "--quiet",
        f"{worker} {numbers_file} 3",
    ])
    assert code == 0
    values = sorted(int(line) for line in out.read_text().split())
    assert values == [i * 3 for i in range(1, 101)]


async def test_end_to_end_json_mode(tmp_path, json_file, workdir):
    script = write_script(
        tmp_path / "ids.sh",
        """\
        #!/usr/bin/env bash
        python3 -c "import json,sys;[print(r['id']) for r in json.load(open(sys.argv[1]))]" "$1"
        """,
    )
    out = tmp_path / "ids.out"
    code = await async_main([
        "--workdir", workdir,
        "--split-by", "json",
        "--json-path", "data.records",
        "--input", json_file,
        "--output", str(out),
        "--quiet",
        f"{script} {{slice}}",
    ])
    assert code == 0
    assert sorted(int(v) for v in out.read_text().split()) == list(range(1, 41))


async def test_failing_command_reports_partial(tmp_path, numbers_file, workdir):
    script = write_script(
        tmp_path / "no.sh",
        """\
        #!/usr/bin/env bash
        echo "nope" >&2
        exit 2
        """,
    )
    out = tmp_path / "x.out"
    code = await async_main([
        "--workdir", workdir,
        "--max-retries", "1",
        "--slice-factor", "1",
        "--min-slice-size", "50",
        "--output", str(out),
        "--quiet",
        f"{script} {numbers_file}",
    ])
    assert code == 3  # EXIT_PARTIAL
    assert out.read_text() == ""            # no successful slice output
    assert "nope" in (tmp_path / "x.out.err").read_text()


async def test_dry_run_does_not_execute(tmp_path, numbers_file, workdir, capsys):
    marker = tmp_path / "ran"
    script = write_script(
        tmp_path / "touch.sh",
        f"""\
        #!/usr/bin/env bash
        touch {marker}
        """,
    )
    code = await async_main([
        "--workdir", workdir, "--dry-run", f"{script} {numbers_file}",
    ])
    assert code == 0
    assert not marker.exists()
    assert "planned distribution" in capsys.readouterr().err


async def test_dry_run_plans_an_even_split_without_touching_nodes(
    tmp_path, numbers_file, workdir, capsys
):
    """Fake hosts with explicit core counts: nothing is contacted, so this is a
    safe way to preview how a cluster would be loaded."""
    nodes = tmp_path / "nodes.ini"
    nodes.write_text("nodeA 1\nnodeB 2\nnodeC 4\n", encoding="utf-8")
    code = await async_main([
        "-n", str(nodes), "--workdir", workdir, "--dry-run",
        "--slice-factor", "2", "--assign", "even",
        f"./tool.sh {numbers_file}",
    ])
    assert code == 0
    err = capsys.readouterr().err
    assert "nodeA" in err and "nodeC" in err
    counts = [
        int(line.split()[-2])
        for line in err.splitlines()
        if line.strip().startswith("node")
    ]
    # 100 lines over 7 slots with factor 2 -> 8 lines per slice -> 13 slices
    assert sum(counts) == 13
    assert max(counts) - min(counts) <= 1, counts


async def test_workdir_is_cleaned_with_flag(tmp_path, numbers_file, worker):
    workdir = str(tmp_path / "scratch")
    code = await async_main([
        "--workdir", workdir, "--clean", "--quiet",
        "--output", str(tmp_path / "o.txt"),
        f"{worker} {numbers_file} 1",
    ])
    assert code == 0
    assert not os.path.exists(workdir)


async def test_bad_input_file_is_a_usage_error(tmp_path, workdir):
    code = await async_main([
        "--workdir", workdir, "--quiet", "./run.sh /nonexistent/input.txt",
    ])
    assert code == 64


def test_parser_maps_flags_onto_config():
    args = build_parser().parse_args([
        "-n", "nodes.ini", "-c", "json", "--json-path", "a.b",
        "-f", "7", "-m", "3", "--assign", "weighted", "--assign-max-skew", "4",
        "-r", "0.5", "--ssh-options=-p 2222 -i /k/id", "-s", "/opt/a:/opt/b",
        "--sync-mode", "nfs", "-i", "5", "-u", "10", "-e", "-d",
        "cmd /data/in.json",
    ])
    config = config_from_args(args)
    assert config.nodes_file == "nodes.ini"
    assert config.split_by == "json" and config.json_path == "a.b"
    assert config.slice_factor == 7 and config.min_slice_size == 3
    assert config.assign == "weighted" and config.assign_max_skew == 4
    assert config.node_factor == 0.5
    assert config.ssh_options == ["-p", "2222", "-i", "/k/id"]
    assert config.sync_dirs == ["/opt/a", "/opt/b"]
    assert config.sync_mode == "nfs"
    assert config.max_failed_times == 5 and config.stuck_factor == 10
    assert config.exit_on_failed_slice is True
    assert config.keep_workdir is False


def test_help_lists_the_assigners(capsys):
    with pytest.raises(SystemExit):
        build_parser().parse_args(["--help"])
    help_text = capsys.readouterr().out
    for name in ("even", "balanced", "weighted", "least-loaded", "random"):
        assert name in help_text
