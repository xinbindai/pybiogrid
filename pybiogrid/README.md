# pybiogrid

A Python/asyncio re-implementation of [BioGrid](https://github.com/xinbindai/biogrid).

Split a large input into slices, run a command on each slice across a pool of
Linux hosts over SSH (or locally as subprocesses), then merge every slice's
stdout and stderr back into single files — in the original input order.

```
pybiogrid -n nodes.yaml --split-by json --json-path data.records \
          --assign even --sync-dir /opt/pipeline \
          --input /data/records.json \
          "/opt/pipeline/run.py --in {slice} --threads 4"
```

## What changed from the Java version

| | Java BioGrid | pybiogrid |
|---|---|---|
| Concurrency | one OS thread per core per node, plus two stream-pump threads per process | one event loop; one coroutine per running slice |
| Input formats | FASTA, text lines | **text lines, JSON arrays**, FASTA (kept) |
| Assignment | shuffled thread list (effectively random) | **pluggable strategies**, default `even` |
| Data staging | rsync | rsync **or NFS** (shared filesystem, zero copying) |
| Node config | `node.ini` | `node.ini` **or YAML/JSON** (which can carry CLI defaults) |
| Killing stuck jobs | `Process.destroy()` — leaves the remote command running | kills the whole **process group** |
| Node health | a single failure deactivates a worker thread | consecutive *infrastructure* failures disable a node; a command's exit code never does |

## Install

```bash
pip install -e .          # add [yaml] for YAML node files
pytest -q                 # 118 tests, ~9s, no cluster needed
```

Requires Python 3.9+. `ssh` and `rsync` must be on the master's PATH for remote
nodes; a localhost-only run needs neither.

See `TESTING.md` (in the testing tree) for the SSH and multi-host test layers —
**the distributed half of this tool is only structurally tested so far.**

## Concepts

**Slice** — one chunk of the input plus its `.out`/`.err` files in the working
directory. **Node** — a host with `slots` worker slots (its usable core count).
**Slot** — one concurrent process on a node. **Assigner** — the policy that
decides which node receives the next slice.

The command template is run once per slice. Point pybiogrid at the input either
by position (Java-style: `-p 1` means the first argument) or, more explicitly,
with `{slice}` plus `--input`:

```bash
# positional: token 1 of the command is the input, and gets replaced
pybiogrid "./analyze.sh /data/input.txt 10"

# explicit: {slice} is replaced wherever it appears
pybiogrid --input /data/input.txt "./analyze.sh --in {slice} --threads 10"
```

## Assignment strategies

This is where "evenly assigned" needs a decision, because **even counts and full
utilization are not simultaneously achievable**. A node with 4 slots finishes
work 4× faster than a node with 1 slot: feed whoever is free and the big node
ends up with 4× the slices; insist on equal counts and the big node must idle
waiting its turn.

| `--assign` | Guarantee | Cost |
|---|---|---|
| **`even`** (default) | Slice counts stay within `--assign-max-skew` (default 1) of each other for the whole run | Big nodes idle while a small node catches up |
| `balanced` | Never leaves a free slot unused; keeps counts as equal as capacity allows | Counts drift toward being proportional to node size |
| `weighted` | Balances slices **per slot** — proportional to node size by design | Counts are deliberately unequal |
| `least-loaded` | Greedy: always the idlest node | No fairness guarantee |
| `random` | The Java behaviour, for comparison | — |

Measured on a 1-slot + 6-slot cluster, 28 slices:

```
--assign even        localhost slots=1  slices=14      127.0.0.1 slots=6  slices=14
--assign weighted    localhost slots=1  slices=4       127.0.0.1 slots=6  slices=24
```

Pick `even` when a slice must be counted per host (licence seats, per-host
quotas, reproducible sharding). Pick `weighted` when you just want the job done
fastest on a heterogeneous cluster. `--assign-max-skew N` dials between them.

**Fairness is best-effort, liveness is not.** If a node hangs, strict evenness
would wedge the entire run: nothing finishes, so the stuck-job watchdog never
gets the statistics it needs to intervene. When free slots and queued slices
coexist with a blocked assigner for `--assign-stall-grace` seconds (default 60,
or immediately if nothing at all is running), the scheduler relaxes the cap for
one dispatch and says so.

Custom strategies are a subclass and one call:

```python
from pybiogrid import Assigner, register_assigner

class PreferGpuNodes(Assigner):
    name = "gpu-first"
    def select(self, candidates):
        gpu = [n for n in candidates if n.host.startswith("gpu")]
        return min(gpu or candidates, key=lambda n: n.assigned)

register_assigner("gpu-first", PreferGpuNodes)
```

## Splitting

`--split-by line` treats each non-blank line as one element. `--split-by json`
reads a JSON array — `--json-path data.records` reaches a nested one — and each
slice file is itself a valid JSON array, so the worker can `json.load()` it
directly. `--split-by fasta` is the Java default, kept for compatibility.

Slice size is derived, not fixed: pybiogrid aims for `slots × --slice-factor`
slices (default factor 20), so there is always work left for a node that
finishes early, then rounds down to a multiple of `--min-slice-size`. A short
final slice is folded into its predecessor, so a worker that needs, say, pairs
of lines never sees a half-sized tail.

New formats register the same way as assigners:

```python
from pybiogrid import Splitter, register_splitter

class CsvRowSplitter(Splitter):
    name = "csv"
    slice_extension = ".csv"
    def elements(self, path): ...   # yield one serialized row at a time
    def render(self, chunk):        # prepend the header to every slice
        return self.header + "".join(chunk)

register_splitter("csv", CsvRowSplitter)
```

## Cluster configuration

Legacy `node.ini` still works verbatim:

```
# host                cores   [ssh options]
localhost             4
node1.lab.local       0               # 0 = detect with nproc over ssh
xdai@node2.lab.local  0.5   -p 2222   # half of its detected cores
```

YAML/JSON adds structure and can carry defaults (command-line flags win):

```yaml
nodes:
  - host: node1.lab.local
    cores: 0
  - host: node2.lab.local
    user: xdai
    cores: 0.5
    ssh_options: ["-p", "2222", "-i", "/home/xdai/.ssh/id_rsa"]
options:
  assign: even
  slice_factor: 20
  sync_mode: rsync
```

`--node-factor 0.5` scales every node at once. Core detection for all nodes
happens concurrently, so a 40-host cluster starts in about one SSH round-trip
rather than forty.

## Data staging

- `--sync-mode rsync` (default) — `--sync-dir` paths are pushed to every remote
  node before the run, and each slice is rsynced to its node just before
  execution, then deleted on the node afterwards.
- `--sync-mode nfs` — nothing is copied. Slices are read from the shared
  working directory in place. Pass `--workdir` on the shared mount; this is the
  right mode when the payload is tens of gigabytes of reference data.
- `--sync-mode none` — skip directory sync, still transfer slices.

## Failure handling

- A command's non-zero exit is the **slice's** fault: the slice is requeued and
  retried up to `--max-retries` (default 3), then dropped from the merged
  output — its stderr is still merged, and the run exits 3.
- A transfer or launch failure is the **node's** fault: the slice is requeued
  untouched and the node is disabled after `--node-failure-limit` consecutive
  failures (default 3). This is the fix for the Java behaviour where one bad
  exit code deactivated a worker.
- `--stuck-factor X` (default 50) kills any slice running more than X times the
  average finished-slice time, once enough slices have finished for the average
  to mean something. The kill targets the process group, so the remote command
  dies with the ssh client instead of being orphaned.
- `--exit-on-failed-slice` aborts the whole run on the first permanent failure.
- `--slice-timeout SEC` adds a hard per-slice limit.

Exit codes: `0` all slices finished · `1` no usable nodes · `2` aborted on a
failed slice · `3` finished with some slices permanently failed · `64` usage
error · `74` I/O error.

## Useful flags

```
--dry-run           split and print the planned per-node distribution,
                    without touching the nodes
-v/--verbose        log every slice completion with its node and duration
-O/--print          merged output to stdout instead of files
-d/--clean          delete the working directory when done (kept by default,
                    so per-slice .out/.err files survive for debugging)
--slice-order id    dispatch in input order instead of biggest-slice-first
```

## Library use

```python
import asyncio
from pybiogrid import RunConfig, get_assigner, get_splitter, build_slices, SliceManager
from pybiogrid.cluster import build_cluster, prepare_workdirs
from pybiogrid.config import resolve_specs
from pybiogrid.scheduler import run_engine

async def main():
    config = RunConfig(command="./analyze.sh in.txt 10", workdir="/tmp/run1")
    nodes = await build_cluster(resolve_specs(config), config)
    await prepare_workdirs(nodes, config)
    paths = get_splitter("line").split("in.txt", config.workdir, "slice_", 500)
    manager = SliceManager(build_slices(paths))
    result = await run_engine(config, nodes, manager, get_assigner("even"))
    manager.merge_to_files("merged.out", "merged.err")
    print(result.per_node)

asyncio.run(main())
```

## Layout

```
src/pybiogrid/
  splitters.py   input -> slice files (line/json/fasta, registry)
  slices.py      Slice + SliceManager: state, statistics, merging
  nodes.py       ComputingNode: slots, ssh argv, capacity accounting
  assigners.py   assignment strategies (registry)
  process.py     asyncio subprocess with timeout and process-group kill
  cluster.py     core detection, workdir setup, rsync/NFS staging
  scheduler.py   the dispatch loop, retries, watchdog
  config.py      RunConfig + node.ini/YAML/JSON parsing
  cli.py         argparse front end
```
