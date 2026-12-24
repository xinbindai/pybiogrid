# Testing pybiogrid's distributed half

Three layers, fastest first. Each catches a class of bug the one above it
cannot, and each is honest about where it stops.

| Layer | Where | What runs | Cost | Catches |
|---|---|---|---|---|
| 1. Unit | `tests/` | local subprocesses, SSH argv asserted against fakes | ~8s, no privileges | logic, quoting, scheduling, retries, merging |
| 2. SSH lab | `tests/integration/` | several real `sshd` on one machine | ~1-2 min, needs root | authentication, real rsync, remote cleanup, dead sshd, orphaned remote processes |
| 3. Real cluster | `tests/multihost/` | containers or VMs, several OSes | minutes, needs Docker/Vagrant | other OpenSSH builds, non-bash shells, real latency, nodes dying mid-run, NFS mode |

The original suite was layer 1 only. For a tool whose whole purpose is SSH
fan-out, that left the important half asserted rather than exercised.

---

## Layer 1 — unit tests

```bash
pytest tests -q
```

No cluster, no privileges. `tests/test_remote.py` checks the *shape* of every
remote command — argv, quoting, the `-e` transport string, the
`; __rc=$?; rm -f ...; exit $__rc` cleanup trailer — against fakes. That catches
quoting bugs. It cannot catch anything about actually connecting.

## Layer 2 — the single-machine SSH lab

```bash
sudo -E pytest tests/integration -v
```

`harness/sshlab.py` starts one `sshd` per node: each on its own port, as its own
Unix user, with its own host key, client key and work directory. To pybiogrid
they are indistinguishable from remote hosts — it authenticates for real, runs
`nproc` over the wire, rsyncs slice files, and deletes them afterwards.

Requires root (to create users and bind ports) plus `sshd`, `ssh`, `rsync`.
Skips itself cleanly otherwise, so `pytest tests` stays safe for everyone.

```
Ubuntu/Debian:  apt-get install -y openssh-server openssh-client rsync
RHEL family:    dnf install -y openssh-server openssh-clients rsync
```

**One trap worth knowing**, because it cost an hour and presents as a bare
`Permission denied (publickey)`: `sshd` opens `authorized_keys` **as the
logging-in user**, not as root. Every directory on the path to it must be
traversable by that user. A pytest `tmp_path` is mode 0700, often under a 0700
parent, so key auth fails with no useful client-side message — the real reason
appears only in `sshd -d` output. Hence `default_lab_root()` under `/var/tmp`
and the explicit check in `SshLab.start()`.

What this layer still cannot test, and does not pretend to:

- **`--sync-dir` with `--sync-mode rsync`.** On one machine the source and
  destination are the same absolute path, so rsync would copy a directory onto
  itself with `--delete`. Layer 3 territory.
- A different OpenSSH, rsync or coreutils build.
- A login shell that is not bash.
- Latency, packet loss, partitions, transfers cut off mid-stream.

## Layer 3 — a real cluster

### Containers (fast, four distributions)

```bash
cd tests/multihost
make up        # build + start + write nodes.yaml
make test
make test-chaos    # kills nodes mid-run; opt-in
make down
```

Four nodes on purpose: Ubuntu 24.04, Debian 12, Rocky 9 and **Alpine 3.20 with
no bash**. The Alpine node is the point of the matrix — any bashism in a remote
command string fails there and nowhere else. (The Java original used
`[[ ... ]]` in its remote `mkdir`, which breaks on exactly such a host; the
Python version uses POSIX `[ ]`, and this is what proves it.)

Core counts are faked per container (2/4/1/3) by shadowing `nproc`, so
`--assign even` and `--assign weighted` produce measurably different
distributions on one cluster.

### Virtual machines (slower, genuinely separate kernels)

```bash
cd tests/multihost
vagrant up
./provision.sh --vagrant
PYBIOGRID_NODES=$PWD/nodes-vagrant.yaml pytest . -v
```

Three VMs on a private network: Ubuntu 24.04, Debian 12, Rocky 9, with 2/4/1
real CPUs. This is the only layer with real network behaviour — `vagrant halt`
mid-run produces genuine connection timeouts rather than an instant
`ECONNREFUSED` on loopback, which is a different code path in practice.

Note these nodes are genuinely remote, so no `transport: ssh` override is
needed. That is itself a test: if a VM run takes the local path, host detection
is broken.

### NFS mode

```bash
docker compose --profile nfs up -d
```

Then point `--workdir` at the shared mount and run with `--sync-mode nfs`.
Needs a privileged container, which is why it is behind a profile.

---

## "pytest tests" printed 24 skipped and nothing ran

That is the expected result in a fresh checkout, and the header tells you why:

```
pybiogrid test layers:
  2. ssh lab      (tests/integration) : SKIP (pybiogrid not importable, not root)
  3. real cluster (tests/multihost)   : SKIP (PYBIOGRID_NODES unset)
```

Neither layer runs by accident, because both need something set up first. To
get layer 2 actually running on a Debian/Ubuntu box:

```bash
# 1. the package must be importable from here
pip install -e ~/project/pybiogrid

# 2. apply the changes in PATCH.md first -- without them, `transport: ssh` is
#    silently ignored, every lab node is treated as local, and the suite tests
#    nothing (several tests will fail rather than lie, but still)

# 3. sshd and rsync on the master
sudo apt-get install -y openssh-server openssh-client rsync

# 4. root, preserving the environment so the venv's pybiogrid is still found
sudo -E "$(command -v pytest)" tests/integration -v
```

A successful layer-2 header reads `2. ssh lab ... : READY`. If it still says
`not root`, you are running the system pytest rather than the one in your
environment; `sudo -E python3 -m pytest tests/integration -v` avoids that.

For layer 3, `make -C tests/multihost up` writes `nodes.yaml` and prints the
exact `PYBIOGRID_NODES=... pytest` line to run.

### Why the skips are loud

An earlier version of this tree used `collect_ignore_glob` to drop the
integration tests when the package was missing. `pytest tests` then reported
"11 skipped" — the thirteen SSH tests were not skipped, they were *invisible*,
and the run looked like a clean pass over the whole suite. A test suite that
can silently not exist is worse than none, so collection now always includes
them, every skip carries its reason (`-rs` prints them), and a run where
nothing executed ends with a banner saying so.

---

## What is still untested after all three

Being explicit, since the point of this document is not to overclaim:

- **Scale.** Everything above runs 3-4 nodes. Behaviour at 40 nodes and
  thousands of slices — file descriptor limits, `MaxStartups` throttling on the
  far side, the dispatch loop's cost — is unmeasured. A load test against a real
  cluster is the next thing worth building.
- **sshd configurations you do not control**: `MaxSessions`, `AllowUsers`,
  `ForceCommand`, SELinux policies, 2FA/`PermitRootLogin` variations.
- **Interrupted transfers.** A slice rsync cut off halfway leaves a partial
  file; the retry path is exercised, but not against genuine truncation.
- **Clock skew** between master and nodes, which the stuck-job watchdog's
  averages do not currently account for (it uses the master's clock only, so
  this is likely fine — but it is unverified).
- **Heterogeneous Python versions** on the nodes, if your workers are Python.
