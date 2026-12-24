"""Tests that run against a *real* cluster: containers or VMs, one host per
node, each with its own OpenSSH.

These are skipped unless ``PYBIOGRID_NODES`` points at a node config. Bring a
cluster up with ``make -C tests/multihost up`` (Docker) or ``vagrant up``
(VMs), then run ``make -C tests/multihost test``.

What this layer catches that the single-machine sshd lab cannot:

* a different OpenSSH/rsync/coreutils version on the far side;
* a login shell that is not bash (the alpine node) -- any bashism in a remote
  command string fails here and nowhere else;
* real per-host core counts, so `even` and `weighted` differ measurably;
* a node that dies mid-run, with real connection timeouts rather than an
  instant ECONNREFUSED on loopback;
* remote state: files actually left behind on a remote filesystem.
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

import pytest
import yaml

NODES_FILE = os.environ.get("PYBIOGRID_NODES", "")
COMPOSE_DIR = os.environ.get("PYBIOGRID_COMPOSE_DIR", "")
ALLOW_CHAOS = os.environ.get("PYBIOGRID_ALLOW_CHAOS") == "1"

pytestmark = pytest.mark.skipif(
    not NODES_FILE or not Path(NODES_FILE).exists(),
    reason="set PYBIOGRID_NODES to a node config describing a running cluster",
)


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------

def node_entries() -> list[dict]:
    document = yaml.safe_load(Path(NODES_FILE).read_text(encoding="utf-8"))
    return document["nodes"] if isinstance(document, dict) else document


def ssh_argv(entry: dict, command: str) -> list[str]:
    target = f"{entry['user']}@{entry['host']}" if entry.get("user") else entry["host"]
    return [
        "ssh", "-q", "-o", "BatchMode=yes",
        "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
        *entry.get("ssh_options", []), target, command,
    ]


def on_node(entry: dict, command: str, timeout: float = 60) -> subprocess.CompletedProcess:
    return subprocess.run(
        ssh_argv(entry, command), capture_output=True, text=True, timeout=timeout
    )


def run_pybiogrid(*args: str, timeout: float = 600) -> subprocess.CompletedProcess:
    argv = [sys.executable, "-m", "pybiogrid.cli", "-n", NODES_FILE, *args]
    return subprocess.run(argv, capture_output=True, text=True, timeout=timeout)


def per_node_counts(stderr: str) -> dict[str, int]:
    """Parse the 'Per-node distribution' block out of pybiogrid's report."""
    counts: dict[str, int] = {}
    inside = False
    for line in stderr.splitlines():
        if line.startswith("Per-node distribution"):
            inside = True
            continue
        if inside:
            if not line.startswith("  "):
                break
            parts = line.split()
            label = parts[0]
            slices = next(
                (int(p.split("=")[1]) for p in parts if p.startswith("slices=")), 0
            )
            counts[label] = counts.get(label, 0) + slices
    return counts


@pytest.fixture(scope="session")
def worker_script(tmp_path_factory) -> Path:
    """A worker deployed to every node via --sync-dir.

    Deliberately `#!/bin/sh`, so it runs on the node whose shell is not bash.
    """
    path = tmp_path_factory.mktemp("pipeline") / "worker.sh"
    path.write_text(
        "#!/bin/sh\n"
        "set -eu\n"
        'while read -r n; do\n'
        '  [ -z "$n" ] && continue\n'
        '  echo "$(hostname) $n"\n'
        "done < \"$1\"\n",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


@pytest.fixture(scope="session")
def input_file(tmp_path_factory) -> Path:
    path = tmp_path_factory.mktemp("data") / "input.txt"
    path.write_text("\n".join(str(i) for i in range(1, 2001)) + "\n", encoding="utf-8")
    return path


# --------------------------------------------------------------------------
# connectivity and detection
# --------------------------------------------------------------------------

def test_every_node_is_reachable():
    for entry in node_entries():
        result = on_node(entry, "echo ready")
        assert result.returncode == 0, (
            f"{entry} unreachable: {result.stderr.strip()}"
        )
        assert "ready" in result.stdout


def test_nodes_are_genuinely_distinct_hosts():
    """Guards against a config that accidentally points twice at one host."""
    ids = []
    for entry in node_entries():
        result = on_node(entry, "hostname; cat /etc/os-release 2>/dev/null | head -1")
        assert result.returncode == 0
        ids.append(result.stdout.strip())
    assert len(set(ids)) == len(ids), f"duplicate hosts in the cluster: {ids}"


def test_core_detection_over_ssh(input_file, worker_script):
    """cores: 0 in the config means pybiogrid must ask each node over ssh."""
    result = run_pybiogrid(
        "--dry-run", "--workdir", "/tmp/biogrid-dryrun",
        f"{worker_script} {input_file}",
    )
    assert result.returncode == 0, result.stderr
    assert "Cluster:" in result.stderr
    # Every node contributed a slot count, so every nproc probe succeeded.
    assert "could not detect cores" not in result.stderr.lower()


# --------------------------------------------------------------------------
# the actual distributed run
# --------------------------------------------------------------------------

def test_full_run_over_ssh_is_complete_and_ordered(tmp_path, input_file, worker_script):
    out = tmp_path / "merged.out"
    result = run_pybiogrid(
        "--sync-dir", str(worker_script.parent),
        "--workdir", str(tmp_path / "master"),
        "--slice-factor", "4",
        "--output", str(out),
        f"{worker_script} {input_file}",
    )
    assert result.returncode == 0, result.stderr

    lines = out.read_text().splitlines()
    assert len(lines) == 2000, f"expected 2000 result lines, got {len(lines)}"
    # Values are intact and in input order, across hosts.
    assert [int(line.split()[1]) for line in lines] == list(range(1, 2001))
    # More than one host really did the work.
    hosts = {line.split()[0] for line in lines}
    assert len(hosts) > 1, f"only one host produced output: {hosts}"


def test_even_and_weighted_differ_on_a_heterogeneous_cluster(
    tmp_path, input_file, worker_script
):
    shared = ["--sync-dir", str(worker_script.parent),
              "--workdir", str(tmp_path / "master"), "--slice-factor", "4"]

    even = run_pybiogrid(*shared, "--assign", "even",
                         "-o", str(tmp_path / "e.out"),
                         f"{worker_script} {input_file}")
    assert even.returncode == 0, even.stderr
    even_counts = per_node_counts(even.stderr)

    weighted = run_pybiogrid(*shared, "--assign", "weighted",
                             "-o", str(tmp_path / "w.out"),
                             f"{worker_script} {input_file}")
    assert weighted.returncode == 0, weighted.stderr
    weighted_counts = per_node_counts(weighted.stderr)

    assert even_counts and weighted_counts
    even_spread = max(even_counts.values()) - min(even_counts.values())
    weighted_spread = max(weighted_counts.values()) - min(weighted_counts.values())
    assert even_spread <= 1, f"even was not even: {even_counts}"
    assert weighted_spread > even_spread, (
        "weighted should track the nodes' differing core counts: "
        f"{weighted_counts}"
    )


def test_json_input_across_the_cluster(tmp_path, worker_script):
    records = [{"id": i, "value": i * 2} for i in range(1, 501)]
    source = tmp_path / "records.json"
    source.write_text(json.dumps({"data": {"records": records}}), encoding="utf-8")

    summer = tmp_path / "pipeline" / "sum.sh"
    summer.parent.mkdir(exist_ok=True)
    summer.write_text(
        "#!/bin/sh\n"
        'exec python3 -c "import json,sys;'
        "print(sum(r['value'] for r in json.load(open(sys.argv[1]))))\" \"$1\"\n",
        encoding="utf-8",
    )
    summer.chmod(0o755)

    out = tmp_path / "sums.out"
    result = run_pybiogrid(
        "--sync-dir", str(summer.parent),
        "--workdir", str(tmp_path / "master"),
        "--split-by", "json", "--json-path", "data.records",
        "--input", str(source),
        "--output", str(out),
        f"{summer} {{slice}}",
    )
    assert result.returncode == 0, result.stderr
    assert sum(int(v) for v in out.read_text().split()) == sum(
        r["value"] for r in records
    )


def test_sync_dir_really_lands_on_every_node(tmp_path, worker_script, input_file):
    marker = worker_script.parent / "SYNC_MARKER"
    marker.write_text(f"synced-{time.time()}\n", encoding="utf-8")

    result = run_pybiogrid(
        "--sync-dir", str(worker_script.parent),
        "--workdir", str(tmp_path / "master"),
        "-o", str(tmp_path / "o.txt"),
        f"{worker_script} {input_file}",
    )
    assert result.returncode == 0, result.stderr

    remote_path = f"{worker_script.parent}/SYNC_MARKER"
    for entry in node_entries():
        check = on_node(entry, f"cat {shlex.quote(remote_path)}")
        assert check.returncode == 0, f"marker missing on {entry}: {check.stderr}"
        assert check.stdout.strip() == marker.read_text().strip()


def test_slice_files_are_cleaned_up_on_the_nodes(tmp_path, worker_script, input_file):
    result = run_pybiogrid(
        "--sync-dir", str(worker_script.parent),
        "--workdir", str(tmp_path / "master"),
        "--slice-factor", "4",
        "-o", str(tmp_path / "o.txt"),
        f"{worker_script} {input_file}",
    )
    assert result.returncode == 0, result.stderr

    for entry in node_entries():
        workdir = entry.get("workdir", "/scratch/biogrid")
        listing = on_node(entry, f"ls {shlex.quote(workdir)} 2>/dev/null | wc -l")
        assert listing.returncode == 0
        assert int(listing.stdout.strip() or 0) == 0, (
            f"slice files left behind on {entry['host']}:{workdir}"
        )


def test_posix_shell_node_is_not_broken_by_bashisms(tmp_path, worker_script, input_file):
    """At least one node must have a non-bash login shell, and must still work."""
    shells = {}
    for entry in node_entries():
        probe = on_node(entry, "readlink -f \"$(command -v sh)\"; command -v bash || echo NOBASH")
        shells[entry["ssh_options"][1] if entry.get("ssh_options") else entry["host"]] = (
            probe.stdout.strip()
        )
    assert any("NOBASH" in value for value in shells.values()), (
        "no bash-free node in the cluster, so POSIX compliance is untested: "
        f"{shells}"
    )

    result = run_pybiogrid(
        "--sync-dir", str(worker_script.parent),
        "--workdir", str(tmp_path / "master"),
        "-o", str(tmp_path / "o.txt"),
        f"{worker_script} {input_file}",
    )
    assert result.returncode == 0, result.stderr
    assert "command not found" not in result.stderr
    assert "unexpected operator" not in result.stderr  # the classic [[ ]] failure


# --------------------------------------------------------------------------
# failure injection -- opt in with PYBIOGRID_ALLOW_CHAOS=1
# --------------------------------------------------------------------------

def compose(*args: str) -> subprocess.CompletedProcess:
    assert COMPOSE_DIR, "PYBIOGRID_COMPOSE_DIR is required for chaos tests"
    return subprocess.run(
        ["docker", "compose", *args], cwd=COMPOSE_DIR,
        capture_output=True, text=True, timeout=180,
    )


@pytest.mark.chaos
@pytest.mark.skipif(not ALLOW_CHAOS, reason="set PYBIOGRID_ALLOW_CHAOS=1")
def test_run_survives_a_node_dying_midway(tmp_path, worker_script, input_file):
    """Stop a container while slices are in flight: the run must finish, the
    dead node's slices must be requeued elsewhere, and nothing may be lost."""
    slow = tmp_path / "pipeline" / "slow.sh"
    slow.parent.mkdir(exist_ok=True)
    slow.write_text(
        '#!/bin/sh\nsleep 2\nwhile read -r n; do [ -z "$n" ] && continue;'
        ' echo "$(hostname) $n"; done < "$1"\n',
        encoding="utf-8",
    )
    slow.chmod(0o755)

    out = tmp_path / "chaos.out"
    process = subprocess.Popen(
        [sys.executable, "-m", "pybiogrid.cli", "-n", NODES_FILE,
         "--sync-dir", str(slow.parent), "--workdir", str(tmp_path / "master"),
         "--slice-factor", "6", "--ssh-timeout", "10",
         "--output", str(out), f"{slow} {input_file}"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        time.sleep(8)  # let the cluster get going
        assert compose("stop", "node-debian").returncode == 0
        stdout, stderr = process.communicate(timeout=900)
    finally:
        compose("start", "node-debian")

    assert process.returncode == 0, f"run did not recover:\n{stderr[-3000:]}"
    assert "disabled" in stderr, "the dead node was never disabled"
    lines = out.read_text().splitlines()
    assert len(lines) == 2000, f"lost work: {len(lines)} of 2000 lines"
    assert [int(line.split()[1]) for line in lines] == list(range(1, 2001))


@pytest.mark.chaos
@pytest.mark.skipif(not ALLOW_CHAOS, reason="set PYBIOGRID_ALLOW_CHAOS=1")
def test_stuck_remote_job_is_really_killed(tmp_path, worker_script, input_file):
    """The watchdog must kill the remote process, not just the local ssh client.

    This is the bug the Java version had: Process.destroy() closed the ssh
    client and left the remote command running forever.
    """
    hang = tmp_path / "pipeline" / "hang.sh"
    hang.parent.mkdir(exist_ok=True)
    hang.write_text(
        '#!/bin/sh\n'
        'if grep -qx "1" "$1"; then exec sleep 900; fi\n'
        'cat "$1"\n',
        encoding="utf-8",
    )
    hang.chmod(0o755)

    result = run_pybiogrid(
        "--sync-dir", str(hang.parent), "--workdir", str(tmp_path / "master"),
        "--slice-factor", "6", "--stuck-factor", "10",
        "--assign-stall-grace", "5", "--max-retries", "1",
        "-o", str(tmp_path / "hang.out"),
        f"{hang} {input_file}",
        timeout=900,
    )
    assert result.returncode in (0, 3), result.stderr
    assert "Killed" in result.stderr or "killed" in result.stderr

    time.sleep(3)
    for entry in node_entries():
        survivors = on_node(entry, "pgrep -f '[s]leep 900' | wc -l")
        assert int(survivors.stdout.strip() or 0) == 0, (
            f"orphaned remote process still running on {entry['host']}"
        )
