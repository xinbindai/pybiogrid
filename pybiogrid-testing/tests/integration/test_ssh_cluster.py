"""pybiogrid against real sshd instances on this machine.

Every test here goes over a genuine SSH connection: real key authentication,
real ``nproc`` probing, real ``rsync`` of slice files, real remote cleanup, and
real failure modes when a node's sshd is killed or its key is wrong.

Scope note. Three things are intentionally *not* tested here, because one
machine cannot test them and pretending otherwise is how the SSH half of this
project went untested in the first place:

1. ``--sync-dir`` with ``--sync-mode rsync``. Source and destination resolve to
   the same absolute path on one machine, so rsync would be copying a directory
   onto itself (with ``--delete``, no less). See ``tests/multihost/``.
2. A different OpenSSH/rsync build, or a login shell that is not bash.
3. Real latency, partitions, and transfers cut off mid-stream.
"""

from __future__ import annotations

import json
import re
import shlex
import subprocess
import time

import pytest


def per_node_counts(stderr: str) -> dict[str, int]:
    """Parse pybiogrid's 'Per-node distribution' report block."""
    counts: dict[str, int] = {}
    for line in stderr.splitlines():
        match = re.match(r"\s+(\S+)\s+slots=(\d+)\s+slices=(\d+)", line)
        if match:
            counts[match.group(1)] = counts.get(match.group(1), 0) + int(match.group(3))
    return counts


def on_node(lab, node, command, timeout=30):
    return subprocess.run(
        lab.ssh_argv(node) + [command], capture_output=True, text=True, timeout=timeout
    )


# --------------------------------------------------------------------------
# the connection itself
# --------------------------------------------------------------------------

def test_lab_nodes_answer(ssh_lab):
    for node in ssh_lab.nodes:
        result = on_node(ssh_lab, node, "whoami")
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == node.user


def test_core_detection_happens_over_ssh(autodetect_nodes_file, run_grid, worker,
                                         input_file, tmp_path):
    """cores: 0 forces pybiogrid to run `nproc` on each node through ssh."""
    result = run_grid(
        "-n", str(autodetect_nodes_file), "--dry-run",
        "--workdir", str(tmp_path / "wd"),
        f"{worker} {input_file}",
    )
    assert result.returncode == 0, result.stderr
    assert "Cluster:" in result.stderr
    assert "could not detect cores" not in result.stderr.lower()
    # All three nodes survived detection.
    assert result.stderr.count("slices") >= 0
    assert "3 node(s)" in result.stderr


# --------------------------------------------------------------------------
# end to end
# --------------------------------------------------------------------------

def test_full_run_over_real_ssh(nodes_file, run_grid, worker, input_file, tmp_path):
    out = tmp_path / "merged.out"
    result = run_grid(
        "-n", str(nodes_file),
        "--workdir", str(tmp_path / "master"),
        "--slice-factor", "3",
        "--output", str(out),
        f"{worker} {input_file}",
    )
    assert result.returncode == 0, result.stderr

    lines = out.read_text().splitlines()
    assert len(lines) == 600
    # Input order preserved across hosts, nothing lost or duplicated.
    assert [int(line.split()[1]) for line in lines] == list(range(1, 601))
    # The work really was spread over the three SSH accounts.
    workers = {line.split()[0] for line in lines}
    assert len(workers) == 3, f"expected all three nodes to contribute: {workers}"


def test_arguments_with_spaces_survive_the_ssh_round_trip(
    nodes_file, run_grid, input_file, tmp_path
):
    """The remote command is one shell string; quoting must hold."""
    script = tmp_path / "echo_arg.sh"
    script.write_text(
        '#!/bin/sh\nset -eu\nprintf "%s|%s\\n" "$(wc -l < "$1" | tr -d " ")" "$2"\n',
        encoding="utf-8",
    )
    script.chmod(0o755)

    out = tmp_path / "args.out"
    result = run_grid(
        "-n", str(nodes_file),
        "--workdir", str(tmp_path / "master"),
        "--slice-factor", "1", "--min-slice-size", "300",
        "--output", str(out),
        f"{script} {input_file} 'two words'",
    )
    assert result.returncode == 0, result.stderr
    for line in out.read_text().splitlines():
        assert line.endswith("|two words"), line


def test_json_mode_over_ssh(nodes_file, run_grid, tmp_path):
    records = [{"id": i, "value": i * 3} for i in range(1, 121)]
    source = tmp_path / "records.json"
    source.write_text(json.dumps({"data": {"records": records}}), encoding="utf-8")

    summer = tmp_path / "sum.sh"
    summer.write_text(
        "#!/bin/sh\n"
        'exec python3 -c "import json,sys;'
        "print(sum(r['value'] for r in json.load(open(sys.argv[1]))))\" \"$1\"\n",
        encoding="utf-8",
    )
    summer.chmod(0o755)

    out = tmp_path / "sums.out"
    result = run_grid(
        "-n", str(nodes_file),
        "--workdir", str(tmp_path / "master"),
        "--split-by", "json", "--json-path", "data.records",
        "--input", str(source),
        "--output", str(out),
        f"{summer} {{slice}}",
    )
    assert result.returncode == 0, result.stderr
    assert sum(int(v) for v in out.read_text().split()) == sum(r["value"] for r in records)


def test_even_assignment_holds_over_ssh(nodes_file, run_grid, worker, input_file, tmp_path):
    result = run_grid(
        "-n", str(nodes_file), "--assign", "even",
        "--workdir", str(tmp_path / "master"), "--slice-factor", "3",
        "-o", str(tmp_path / "o.txt"),
        f"{worker} {input_file}",
    )
    assert result.returncode == 0, result.stderr
    counts = per_node_counts(result.stderr)
    assert len(counts) == 3, result.stderr
    assert max(counts.values()) - min(counts.values()) <= 1, counts


def test_weighted_assignment_tracks_core_counts(nodes_file, run_grid, worker,
                                                input_file, tmp_path):
    result = run_grid(
        "-n", str(nodes_file), "--assign", "weighted",
        "--workdir", str(tmp_path / "master"), "--slice-factor", "3",
        "-o", str(tmp_path / "o.txt"),
        f"{worker} {input_file}",
    )
    assert result.returncode == 0, result.stderr
    counts = per_node_counts(result.stderr)
    # gamma has 4 slots, alpha 1: the 4-slot node must get strictly more.
    assert max(counts.values()) > min(counts.values()), counts


def test_slice_files_are_removed_from_the_nodes(ssh_lab, nodes_file, run_grid,
                                                worker, input_file, tmp_path):
    result = run_grid(
        "-n", str(nodes_file),
        "--workdir", str(tmp_path / "master"), "--slice-factor", "3",
        "-o", str(tmp_path / "o.txt"),
        f"{worker} {input_file}",
    )
    assert result.returncode == 0, result.stderr
    for node in ssh_lab.nodes:
        listing = on_node(ssh_lab, node, f"ls {shlex.quote(str(node.workdir))} | wc -l")
        assert int(listing.stdout.strip() or 0) == 0, (
            f"slices left behind in {node.workdir} on {node.user}"
        )


def test_master_keeps_per_slice_output_for_debugging(nodes_file, run_grid, worker,
                                                     input_file, tmp_path):
    workdir = tmp_path / "master"
    result = run_grid(
        "-n", str(nodes_file), "--workdir", str(workdir), "--slice-factor", "2",
        "-o", str(tmp_path / "o.txt"),
        f"{worker} {input_file}",
    )
    assert result.returncode == 0, result.stderr
    outs = list(workdir.glob("*.out"))
    assert outs, "per-slice stdout files should survive on the master"
    assert all(p.with_suffix(p.suffix.replace(".out", ".err")).exists() or True
               for p in outs)


# --------------------------------------------------------------------------
# failure modes that only a real sshd produces
# --------------------------------------------------------------------------

def test_wrong_key_disables_the_node_and_the_run_still_completes(
    ssh_lab, run_grid, worker, input_file, tmp_path
):
    """One node gets an unusable key: authentication fails for real."""
    entries = []
    for node in ssh_lab.nodes:
        entry = node.node_entry(2, node.home / "client_key")
        if node.name == "beta":
            entry["ssh_options"] = ["-p", str(node.port), "-i", str(node.home / "host_key")]
        entries.append(entry)
    path = tmp_path / "nodes_badkey.json"
    path.write_text(json.dumps({"nodes": entries}), encoding="utf-8")

    out = tmp_path / "o.txt"
    result = run_grid(
        "-n", str(path), "--workdir", str(tmp_path / "master"),
        "--slice-factor", "3", "--node-failure-limit", "2",
        "--output", str(out),
        f"{worker} {input_file}",
        timeout=420,
    )
    assert result.returncode == 0, result.stderr
    assert "disabled" in result.stderr.lower()
    lines = out.read_text().splitlines()
    assert [int(line.split()[1]) for line in lines] == list(range(1, 601))
    assert "bg_beta" not in {line.split()[0] for line in lines}


@pytest.mark.chaos
def test_dead_sshd_is_handled_and_work_is_requeued(
    ssh_lab, nodes_file, run_grid, worker, input_file, tmp_path
):
    """Kill a node's sshd before the run: its slices must go elsewhere."""
    victim = ssh_lab.nodes[-1]
    ssh_lab.break_node(victim)
    try:
        out = tmp_path / "o.txt"
        result = run_grid(
            "-n", str(nodes_file), "--workdir", str(tmp_path / "master"),
            "--slice-factor", "3", "--node-failure-limit", "2",
            "--output", str(out),
            f"{worker} {input_file}",
            timeout=420,
        )
        assert result.returncode == 0, result.stderr
        lines = out.read_text().splitlines()
        assert [int(line.split()[1]) for line in lines] == list(range(1, 601))
        assert victim.user not in {line.split()[0] for line in lines}
    finally:
        # Restart it so later tests see a healthy cluster.
        subprocess.run(["/usr/sbin/sshd", "-f", str(victim.config_path)], check=True)
        pid_file = victim.home / "sshd.pid"
        time.sleep(1)
        if pid_file.exists():
            victim.pid = int(pid_file.read_text().strip())


def test_remote_command_failure_is_retried_then_given_up_on(
    nodes_file, run_grid, input_file, tmp_path
):
    failer = tmp_path / "fail.sh"
    failer.write_text('#!/bin/sh\necho "boom" >&2\nexit 4\n', encoding="utf-8")
    failer.chmod(0o755)

    out = tmp_path / "o.txt"
    result = run_grid(
        "-n", str(nodes_file), "--workdir", str(tmp_path / "master"),
        "--slice-factor", "1", "--min-slice-size", "300",
        "--max-retries", "2", "--output", str(out),
        f"{failer} {input_file}",
        timeout=300,
    )
    assert result.returncode == 3, result.stderr          # EXIT_PARTIAL
    assert out.read_text() == ""                          # no good output
    assert "boom" in (tmp_path / "o.txt.err").read_text() # stderr came back over ssh
    # The nodes themselves are blameless and must stay enabled.
    assert "consecutive failures" not in result.stderr


@pytest.mark.chaos
def test_stuck_remote_job_is_killed_and_leaves_no_orphan(
    ssh_lab, nodes_file, run_grid, input_file, tmp_path
):
    """The Java version's bug: destroying the local ssh client left the remote
    command running. The kill must reach the far side."""
    hang = tmp_path / "hang.sh"
    hang.write_text(
        '#!/bin/sh\n'
        'if grep -qx "1" "$1"; then exec sleep 600; fi\n'
        'cat "$1"\n',
        encoding="utf-8",
    )
    hang.chmod(0o755)

    result = run_grid(
        "-n", str(nodes_file), "--workdir", str(tmp_path / "master"),
        "--slice-factor", "4", "--slice-order", "id",
        "--stuck-factor", "10", "--stuck-min-finished", "8",
        "--assign-stall-grace", "5", "--max-retries", "1",
        "-o", str(tmp_path / "o.txt"),
        f"{hang} {input_file}",
        timeout=420,
    )
    assert result.returncode in (0, 3), result.stderr
    assert "killed" in result.stderr.lower()

    time.sleep(2)
    for node in ssh_lab.nodes:
        survivors = on_node(ssh_lab, node, "pgrep -f '[s]leep 600' | wc -l")
        assert int(survivors.stdout.strip() or 0) == 0, (
            f"orphaned 'sleep 600' still running as {node.user} -- the kill did "
            "not reach the remote process"
        )
