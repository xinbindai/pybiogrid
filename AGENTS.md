# AGENTS.md — pybiogrid

Context for an AI assistant working on this project in an editor. Read this
before editing, and prefer the facts here over guesses from file names.

**Put this file where your assistant reads it:**

| Assistant | Path |
|---|---|
| Claude Code | `CLAUDE.md` (or keep `AGENTS.md`; both are read) |
| GitHub Copilot | `.github/copilot-instructions.md` |
| Cursor | `.cursor/rules/pybiogrid.md` or `.cursorrules` |
| Continue / Cody / others | `AGENTS.md` is the de-facto default |

A symlink is fine: `ln -s AGENTS.md CLAUDE.md`.

---

## 1. What this is

**pybiogrid** splits a large input file into *slices*, runs a command once per
slice across a pool of Linux hosts over SSH (or locally as subprocesses), then
merges every slice's stdout and stderr back into single files **in input
order**. Master/worker, no daemon, no queue, no database — the master process
is the whole control plane and exits when the work is done.

It is a Python/asyncio re-implementation of the Java tool at
<https://github.com/xinbindai/biogrid>, written for bioinformatics pipelines
(BLAST-style fan-out over sequence or record batches).

**Two repositories / trees are in play.** Keep them straight:

```
pybiogrid/                     # the package
  pyproject.toml
  src/pybiogrid/*.py           # 9 modules, ~2.7k lines
  tests/*.py                   # layer 1: unit tests, ~1.6k lines, 118 tests
  examples/
  README.md

pybiogrid-testing/             # the SSH/cluster test layers (delivered separately)
  harness/sshlab.py            # starts real sshd instances on one machine
  tests/conftest.py            # layer-status reporting
  tests/integration/           # layer 2: 13 tests against real sshd
  tests/multihost/             # layer 3: 11 tests against containers/VMs
  PATCH.md                     # changes the package needs first — see §9
  TESTING.md                   # the runbook
```

The intended end state is one repository: move `harness/` and
`tests/integration/`, `tests/multihost/` into the package repo so a single
`pytest` covers all three layers.

---

## 2. Data flow

```
input file (text lines | JSON array | FASTA)
   │  splitters.py            → N slice files in the master's workdir
   ▼
SliceManager (slices.py)      → owns status of every slice
   │
   │  ◄── Engine dispatch loop (scheduler.py)
   │        asks an Assigner (assigners.py) which node gets the next slice
   ▼
ComputingNode (nodes.py)      → host + slots + ssh argv + capacity accounting
   │
   │  cluster.py: push_slice() rsyncs the slice (or skips: local / NFS)
   ▼
Command (process.py)          → asyncio subprocess, stdout/stderr → per-slice
   │                            .out/.err files on the MASTER
   ▼
SliceManager.merge()          → concatenate .out and .err in slice-id order
```

Every slice's output is written on the master, never fetched afterwards: for a
remote node the output streams back through the ssh pipe directly into
`slice_N.slice.out`. There is no result-collection phase, which is why a killed
node loses nothing but the in-flight slice.

---

## 3. Module map

Read the module before changing it; each has a docstring stating its contract.

| Module | Responsibility | Do not put here |
|---|---|---|
| `status.py` | `Status` enum: READY / RUNNING / FINISHED / FAILED / FAILED_TO_RUN / SKIPPED | anything else |
| `splitters.py` | input → slice files; registry (`line`, `json`, `fasta`); `compute_slice_size()` | scheduling, I/O to nodes |
| `slices.py` | `Slice`, `SliceManager`: state transitions, statistics, merging | subprocess work |
| `nodes.py` | `NodeSpec` (config) and `ComputingNode` (runtime): slot accounting, ssh argv construction, `is_local_host()` | policy decisions |
| `assigners.py` | assignment strategies + registry. **The pluggable policy layer** | capacity filtering (the engine does that) |
| `process.py` | `Command`: one asyncio subprocess, timeout, process-group kill | any pybiogrid domain concept |
| `cluster.py` | bring-up: core detection, workdir creation, rsync/NFS staging, `Reporter` | per-slice scheduling |
| `scheduler.py` | `Engine`: dispatch loop, retries, watchdog, stall guard, `RunResult` | transport details |
| `config.py` | `RunConfig` + node.ini/YAML/JSON parsing, command templating | runtime state |
| `cli.py` | argparse front end, orchestration, dry-run simulation | business logic |

`FAILED_TO_RUN` vs `FAILED` is load-bearing — see §6.

---

## 4. Concurrency model

- **One event loop. One coroutine per *running slice*.** Not one per slot, not
  one per node. A 500-slot cluster costs 500 coroutines, versus the Java
  version's 500 OS threads plus two stream-pump threads per process.
- **A central dispatch loop makes all placement decisions** (`Engine._dispatch`).
  This is what makes assignment pluggable: the loop filters nodes to those that
  are enabled *and* have a free slot, then asks the assigner to pick one.
  Assigners never think about capacity.
- **`SliceManager` is deliberately not thread-safe, and must stay that way.**
  All mutation happens between `await` points on one loop, so no locks are
  needed. Its docstring says this. **If you move any mutation into a thread or
  `run_in_executor`, you must add locking** — do not quietly introduce a race.
- Background tasks: `_watchdog` (stuck-job killer) and `_progress_loop`. Both
  are cancelled in `run()`'s `finally`.

---

## 5. Assignment strategies — the central design decision

Read this before touching `assigners.py` or `--assign`.

**Even slice counts and full utilization are mutually exclusive.** A node with
4 slots finishes work 4× faster than a node with 1 slot. Feed whoever is free
and the big node ends up with 4× the slices (counts unequal). Insist on equal
counts and the big node must idle waiting its turn (utilization lost). There is
no third option; the project exposes the choice rather than hiding it.

| `--assign` | Guarantee | Cost |
|---|---|---|
| **`even`** (default) | counts stay within `--assign-max-skew` (default 1) for the whole run | big nodes idle while a small node catches up |
| `balanced` | never leaves a free slot unused | counts drift toward proportional to node size |
| `weighted` | balances slices **per slot** | counts deliberately unequal |
| `least-loaded` | greedy, lowest busy fraction | no fairness guarantee |
| `random` | the Java behaviour, for comparison | — |

Measured on a 1-slot + 6-slot cluster, 28 slices:

```
--assign even       localhost slots=1 slices=14    127.0.0.1 slots=6 slices=14
--assign weighted   localhost slots=1 slices=4     127.0.0.1 slots=6 slices=24
```

`even` returns `None` from `select()` on purpose when every free node is
already ahead — that is the mechanism, not a bug.

### Fairness is best-effort; liveness is not

A hung node holds the fairness floor down: nothing finishes, so the stuck-job
watchdog never accumulates the average runtime it needs to intervene, and the
run wedges. `Engine._guard_against_stall()` breaks this: when free slots and
queued slices coexist with a blocked assigner for `--assign-stall-grace`
seconds (default 60, or **immediately** when nothing at all is running), it
dispatches anyway and logs that it relaxed the cap.

**Do not "simplify" this away.** Removing it reintroduces a deadlock that the
unit test `test_stuck_slice_is_killed_by_the_watchdog` catches only because the
grace is lowered to 0.5s in that test.

### Adding a strategy

```python
from pybiogrid import Assigner, register_assigner

class PreferGpuNodes(Assigner):
    name = "gpu-first"
    description = "shown in --help"
    def select(self, candidates):          # candidates all have a free slot
        gpu = [n for n in candidates if n.host.startswith("gpu")]
        return min(gpu or candidates, key=lambda n: n.assigned)

register_assigner("gpu-first", PreferGpuNodes)
```

`prepare(nodes, total_slices)` is called once before dispatch. Returning `None`
means "wait"; the stall guard protects you from deadlocking the run.

---

## 6. Failure model

**Blame is split between the slice and the node.** This is a deliberate fix to
the Java behaviour, where any non-zero exit deactivated a worker thread — so a
job that always exited 1 would disable the entire cluster.

| What happened | Status | Slice | Node |
|---|---|---|---|
| command exits non-zero | `FAILED` | retried up to `--max-retries` (default 3), then dropped from merged output | **not blamed**; failure streak reset |
| killed by watchdog / timeout | `FAILED` | counts against retry budget | blamed (`release(ok=False)`) |
| slice transfer fails (rsync/ssh) | — | requeued untouched, budget **not** consumed | blamed; disabled after `--node-failure-limit` consecutive (default 3) |
| subprocess could not launch | `FAILED_TO_RUN` | requeued untouched | blamed |

Stderr of a failed slice is **always** merged, even when its stdout is
excluded — that is where the diagnosis lives.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | every slice finished |
| 1 | no usable nodes (all disabled) |
| 2 | aborted via `--exit-on-failed-slice` |
| 3 | finished, but some slices permanently failed |
| 64 | usage / config error |
| 74 | I/O error |

### Watchdog

`--stuck-factor X` (default 50) kills any slice running more than X times the
average finished-slice runtime, once `--stuck-min-finished` slices have
finished (so the average means something). The kill targets the **process
group**, not just the pid — see §7.

---

## 7. The remote execution contract

Changing any of this breaks real clusters in ways the unit tests cannot see.
`tests/test_remote.py` asserts the *shape* of these commands against fakes.

1. **Remote command strings must be POSIX `sh`, never bash.** Some nodes have
   no bash at all (Alpine). Use `[ ... ]`, not `[[ ... ]]`. The Java original
   used `[[ ]]` in its remote `mkdir` and breaks on such a host. The layer-3
   matrix includes a bash-free node specifically to catch regressions here.
2. **Quoting**: the remote command is one shell string. Build it with
   `" ".join(shlex.quote(token) for token in argv)`. Local nodes get the argv
   directly (`["/opt/tool.sh", slice_path, "10"]`), with no shell at all.
3. **The wrapper** (`nodes.tie_to_connection`) around every remote slice command.
   A background watcher kills the remote process group when the ssh connection
   closes; killing the local ssh client alone leaves the remote job running. It
   needs `Command(lifeline=True)`, which holds ssh's stdin open. For
   non-shared-fs nodes it also runs `rm -f <remote slice>` afterwards. The exit code must survive
   the cleanup — retry logic depends on it.
4. **Process-group kill.** Every subprocess starts with
   `start_new_session=True`, and `_terminate()` uses `os.killpg`. Killing only
   the ssh client leaves the remote command running and orphaned — that was a
   real Java bug. `test_timeout_kills_the_whole_process_group` verifies a
   grandchild dies.
5. **rsync transport**: `-e "<ssh plus its options>"`, with the target as
   `user@host:workdir/`. Default ssh options are in
   `nodes.DEFAULT_SSH_OPTIONS` (`-q`, `PasswordAuthentication=no`,
   `StrictHostKeyChecking=no`, `UserKnownHostsFile=/dev/null`).
6. **Staging modes**: `rsync` copies sync-dirs and each slice; `nfs` copies
   nothing and reads slices from a shared workdir in place; `none` skips
   directory sync but still transfers slices.

---

## 8. Testing status — read before claiming anything works

| Layer | Location | Status | Covers |
|---|---|---|---|
| 1. Unit | `pybiogrid/tests/` | **118 tests passing, verified** | logic, splitting, scheduling, retries, merging, process-group kills, SSH argv *shape* against fakes |
| 2. SSH lab | `pybiogrid-testing/tests/integration/` | **13 tests passing** (2026-12-23, in the `tests/integration/docker` container) | real key auth, real rsync, remote cleanup, dead sshd, orphaned remote processes |
| 3. Real cluster | `pybiogrid-testing/tests/multihost/` | **11 tests passing, chaos included** (2026-12-23, four local containers) | other OpenSSH builds, non-bash shells, real latency, nodes dying mid-run, NFS |

**The honest summary: the SSH path is tested, but only on one physical
machine.** Layers 2 and 3 pass against sshd instances and containers; separate
hosts, real latency, NFS and scale remain unverified (§13).

The harness itself (`harness/sshlab.py`) **has** been verified by hand: three
real `sshd` instances on separate ports as separate Unix users, answering
`nproc`, accepting a real `rsync`, producing a genuine `Permission denied
(publickey)` on a wrong key and `Connection refused` when killed, with clean
teardown.

### Running the layers

```bash
# layer 1 — no privileges, ~8s
cd pybiogrid && pytest tests -q

# layer 2 — in a container; no sudo or local sshd needed (run from the repo root)
docker build -t pybiogrid-layer2 pybiogrid-testing/tests/integration/docker
docker run --rm --init -v "$PWD":/repo:ro pybiogrid-layer2

# layer 2 — directly on this machine: needs root, sshd, rsync
pip install -e ~/project/pybiogrid
sudo apt-get install -y openssh-server openssh-client rsync
cd pybiogrid-testing && sudo -E python3 -m pytest tests/integration -v

# layer 3 — needs Docker (or Vagrant for real VMs)
cd pybiogrid-testing/tests/multihost
make up && make test        # make test-chaos for failure injection
make down
```

Use `sudo -E python3 -m pytest`, not `sudo pytest`: the latter picks up the
system pytest and loses the environment's `pybiogrid`.

Layers 2 and 3 skip themselves when unconfigured, and the session header always
states each layer's readiness:

```
pybiogrid test layers:
  2. ssh lab      (tests/integration) : SKIP (pybiogrid not importable, not root)
  3. real cluster (tests/multihost)   : SKIP (PYBIOGRID_NODES unset)
```

If a run executes nothing, it ends with a red `NOTHING RAN` banner. That
reporting exists because an earlier version used `collect_ignore_glob` and
printed "11 skipped" while 13 SSH tests were invisible — a run that verified
nothing looked like a pass. **Never reintroduce silent collection skipping.**

Note: the integration and multihost tests are *synchronous* (they invoke the
CLI as a subprocess), so `asyncio_mode` does not affect them. Only layer 1
needs `pytest-asyncio`.

---

## 9. REQUIRED before layer 2 means anything

**Status: applied to the package.** Change 4 compares inodes over ssh rather
than trusting a loopback address; see the note at the top of `PATCH.md`.


`pybiogrid-testing/PATCH.md` specifies seven changes to the package. Apply them
first. Without them, `transport: ssh` in a node config is **silently ignored**
(unknown keys are dropped by `_spec_from_mapping`), every lab node resolves to
`127.0.0.1` and takes the local subprocess path, and the suite exercises no SSH
at all.

| # | Change | Why |
|---|---|---|
| 1 | `NodeSpec.transport` = `auto` \| `ssh` \| `local`, plus per-node `workdir` | `is_local_host()` short-circuits loopback, so a one-machine cluster cannot be tested; also needed to ssh locally as another user |
| 2 | `RunConfig.force_remote`; expose `stuck_min_finished` on the CLI | global override; the watchdog tests need the flag |
| 3 | `build_cluster()` honours transport and per-node workdir | makes 1 effective |
| 4 | Two self-overwrite guards | **data-eating bugs**: with ssh to this machine and a shared workdir, remote cleanup `rm -f` deletes the *master's* slice; a sync-dir rsync copies a directory onto itself with `--delete` |
| 5 | `--force-remote`, `--stuck-min-finished` in `cli.py` | wiring |
| 6 | `ComputingNode.label` includes the ssh port when given | four containers reachable as `grid@127.0.0.1:2220x` otherwise collapse to one key in `RunResult.per_node`, making the distribution unreportable |
| 7 | `pyproject.toml`: register the `chaos` marker | avoids `PytestUnknownMarkWarning` |

Change 4 is the one to not skip. It only triggers in the ssh-to-localhost
configuration, which is exactly why it would otherwise go unnoticed.

---

## 10. Known traps

Each of these cost real debugging time. Symptom → cause → fix.

1. **`Permission denied (publickey)` with a correct key.**
   `sshd` opens `authorized_keys` **as the logging-in user**, not as root, so
   every directory on the path must be traversable by that user. A pytest
   `tmp_path` is mode 0700, often under a 0700 parent. The client-side message
   says nothing; the real reason appears only in `sshd -d` output
   (`Could not open user '...' authorized keys ... Permission denied`).
   → The harness roots itself under `/var/tmp` and checks ancestors up front
   (`untraversable_ancestors()`).

2. **`sshd` refuses to start: `Missing privilege separation directory`.**
   → `mkdir -p /run/sshd && chmod 755 /run/sshd`.

3. **`Invalid user <name>` from sshd although `id <name>` works.**
   `useradd` leaves `!` in `/etc/shadow`; some sshd builds treat a locked
   account as invalid when `UsePAM no`. → `usermod -p '*' <user>`.

4. **`-P "-p 2222"` fails with "expected one argument".**
   argparse treats a value starting with `-` as an option. → Use
   `--ssh-options="-p 2222"`, attached `-P"-p 2222"`, or the repeatable
   `--ssh-option -p --ssh-option 2222`.

5. **Nodes that differ only by port report as one node.** See §9 item 6.

6. **ssh-to-localhost with a shared workdir deletes the master's slices.**
   See §9 item 4. Guard, do not document around it.

7. **A dry run must not touch the cluster.** `--dry-run` skips
   `prepare_workdirs` and `sync_data` and only creates the local workdir. It
   still probes core counts when the config says `cores: 0`, because slice
   sizing depends on them. Keep that boundary.

8. **`is_local_host()` is resolution-based.** It checks loopback and this
   machine's interface addresses. Anything that changes it affects whether a
   node uses ssh at all — the highest-blast-radius function in the codebase.

---

## 11. House rules for changes

- **POSIX `sh` in every remote command string.** No bashisms. (§7.1)
- **No locks in `SliceManager`** unless you also move work off the loop. (§4)
- **Never blame a node for a command's exit code.** (§6)
- **Kill process groups, not pids.** (§7.4)
- **New input formats** go through `register_splitter`, not an `if` in the
  engine. **New placement policies** go through `register_assigner`.
- **Public API** is what `src/pybiogrid/__init__.py` exports. Adding to it is a
  commitment; prefer internal helpers.
- **Error messages name the fix**, not just the problem. Existing style:
  `"The command uses the {slice} placeholder, so pass the file to split with
  --input."` Match it.
- **Every option needs a `--help` string that says what happens, including the
  default.** `--help` lists the assigners with their descriptions; keep that
  generated from the registry, not hand-written.
- Python ≥ 3.9. `from __future__ import annotations` at the top of every
  module; no 3.10+ syntax (`X | Y` at runtime, `match`).
- Keep `pytest tests -q` under ~10 seconds. Anything slower belongs in layer 2
  or 3 behind a skip.

---

## 12. Verifying a change

Before saying a change works:

1. `cd pybiogrid && pytest tests -q` — all 118 green.
2. If you touched remote command construction: `pytest tests/test_remote.py -v`,
   then **run layer 2** (`sudo -E python3 -m pytest tests/integration -v`).
   Argv assertions alone do not prove an ssh change works.
3. If you touched assignment: run the engine tests and check a real
   distribution, e.g.
   `pybiogrid -n nodes.ini --assign even ... 2>&1 | grep -A5 "Per-node"`.
4. If you touched the watchdog, stall guard, or retries: those are timing
   tests. Run the suite **three times** — they have been stable at 3× here, and
   a flake means the change is wrong, not the test.
5. State plainly which layers ran. "Tests pass" without naming the layer is the
   failure mode this document exists to prevent.

Linting: `python3 -m pyflakes src/pybiogrid/*.py tests/*.py` should be silent.

---

## 13. Unverified areas — do not claim these work

- Separate physical hosts: layers 2 and 3 have only run on one machine.
- **Scale**: everything tested runs 1–4 nodes. 40 nodes and thousands of slices
  is unmeasured — fd limits, sshd `MaxStartups` throttling, dispatch loop cost.
- sshd configurations not under our control: `MaxSessions`, `AllowUsers`,
  `ForceCommand`, SELinux, 2FA.
- Interrupted transfers: a slice rsync truncated halfway. The retry path is
  exercised, but not against genuine truncation.
- Clock skew between master and nodes (the watchdog uses the master's clock
  only, so this is probably fine — but unverified).
- Heterogeneous Python versions on nodes, if the workers are Python.
- NFS mode end to end (the compose profile exists; it has not been run).

---

## 14. Glossary

| Term | Meaning |
|---|---|
| **slice** | one chunk of input plus its `.out`/`.err` files in the master's workdir |
| **element** | one splittable unit: a non-blank line, a JSON array item, or a FASTA record |
| **node** | a host with `slots` worker slots |
| **slot** | one concurrent process on a node; `cores × --node-factor` |
| **assigner** | the policy choosing which node receives the next slice |
| **slice factor** | `--slice-factor N` aims for `slots × N` slices, so fast nodes always have work left to steal |
| **skew** | how far a node may run ahead of the least-loaded node in slice count (`--assign-max-skew`) |
| **chaos test** | a layer-3 test that stops a node mid-run; opt-in via `PYBIOGRID_ALLOW_CHAOS=1` |

---

## 15. Command reference

```bash
# local run, split by line, 1 process per core
pybiogrid "./analyze.sh /data/input.txt 10"

# cluster, JSON array input, even distribution, push a pipeline directory
pybiogrid -n nodes.yaml --split-by json --json-path data.records \
          --assign even --sync-dir /opt/pipeline \
          --input /data/records.json \
          "/opt/pipeline/run.py --in {slice} --threads 4"

# shared filesystem: copy nothing
pybiogrid -n nodes.yaml --sync-mode nfs --workdir /nfs/scratch/run1 \
          "/nfs/pipeline/run.py /nfs/data/input.json"

# preview the distribution without touching the nodes
pybiogrid -n nodes.yaml --dry-run "./analyze.sh /data/input.txt"
```

Node config — legacy `node.ini` (still supported verbatim):

```
# host                cores   [ssh options]
localhost             4
node1.lab.local       0               # 0 = detect via nproc over ssh
xdai@node2.lab.local  0.5   -p 2222   # half of its detected cores
```

YAML/JSON (adds `transport`, per-node `workdir`, and embedded CLI defaults):

```yaml
nodes:
  - host: node1.lab.local
    cores: 0
  - host: 127.0.0.1
    user: grid
    cores: 2
    transport: ssh          # force the ssh path despite loopback (see §9)
    workdir: /scratch/biogrid
    ssh_options: ["-p", "22201", "-i", "/path/to/key"]
options:                     # command-line flags override these
  assign: even
  slice_factor: 20
```
