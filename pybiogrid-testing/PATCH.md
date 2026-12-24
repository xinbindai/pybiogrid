# Changes pybiogrid needs before the SSH tests can run

> **Status: applied**, with one deliberate difference in change 4. Both guards
> compare inodes over ssh (`cluster.is_masters_own_path`) instead of relying on
> `is_local_host()`. The layer-3 containers are also reached at `127.0.0.1`, so
> the address check written below would have skipped every `--sync-dir` push to
> them. Unit tests: `pybiogrid/tests/test_transport.py`.

The integration suite exposed a gap in the package itself. `is_local_host()`
resolves a hostname and silently takes the local subprocess path for anything
on a loopback or local interface — so pointing pybiogrid at `127.0.0.1:22100`
*looks* like a remote cluster and tests nothing at all. There is currently no
way to force the SSH transport.

That is worth fixing on its own merits, not just for tests: running through ssh
to the local machine is how you validate a deployment, and how you run as a
different user on the same box.

Five changes, in dependency order. Apply them to the package as delivered
earlier in this conversation.

---

## 1. `nodes.py` — per-node transport and work directory

Add two fields to `NodeSpec`:

```python
@dataclass
class NodeSpec:
    host: str
    cores: float = 0.0
    user: Optional[str] = None
    ssh_options: List[str] = field(default_factory=list)

    transport: str = "auto"
    """How to reach this node.

    ``auto``  -- resolve the hostname; loopback/local addresses run as local
                 subprocesses (the default, and what you want in production).
    ``ssh``   -- always go through ssh, even to this machine. Needed to test a
                 cluster on one host, and to run as another user locally.
    ``local`` -- never use ssh, even for a hostname that resolves elsewhere.
    """

    workdir: Optional[str] = None
    """Overrides the global ``--workdir`` for this node. Essential when several
    "nodes" share a filesystem, and useful when hosts mount their scratch space
    at different paths."""
```

and accept both in `_spec_from_mapping` (`config.py`):

```python
    transport = str(item.get("transport", "auto")).lower()
    if transport not in {"auto", "ssh", "local"}:
        raise ConfigError(
            f"Invalid transport {transport!r} for node {host!r}; "
            "use auto, ssh or local"
        )
    workdir = item.get("workdir")
    return NodeSpec(host=host, cores=cores, user=user,
                    ssh_options=list(ssh_options),
                    transport=transport,
                    workdir=str(workdir) if workdir else None)
```

The legacy `node.ini` parser is left alone — these are structured-config
features, and `node.ini` has no room for them.

## 2. `config.py` — a global override and a missing flag

```python
    force_remote: bool = False
    """Treat every node as remote regardless of how its hostname resolves."""
```

Also expose `stuck_min_finished` on the CLI; it exists in `RunConfig` but has
no flag, and the watchdog tests need to set it.

## 3. `cluster.py` — honour the transport

In `build_cluster`, replace

```python
        is_local = is_local_host(spec.host)
```

with

```python
        if spec.transport == "ssh":
            is_local = False
        elif spec.transport == "local":
            is_local = True
        else:
            is_local = is_local_host(spec.host)
        if config.force_remote and spec.transport != "local":
            is_local = False
```

and pass the per-node work directory through:

```python
        return ComputingNode(
            host=spec.host,
            slots=slots,
            workdir=spec.workdir or config.workdir,
            ...
        )
```

`detect_cores`, `prepare_workdirs` and `push_slice` all branch on
`node.is_local`, so they pick this up with no further change: a forced-remote
node gets its `nproc` probed over ssh, its work directory created over ssh, and
its slices rsynced.

## 4. `cluster.py` — two self-overwrite guards

Forcing ssh to the local machine creates a hazard that cannot occur on a real
cluster, and it would eat the user's data rather than just fail a test.

**(a) A node sharing the master's work directory.** `_build_command` appends
`rm -f <remote slice>` after the remote command. If the node's work directory
*is* the master's, that deletes the master's own slice file — and with it the
ability to retry. Refuse at startup:

```python
    master_workdir = os.path.realpath(config.workdir)
    for node in nodes:
        if node.is_local or node.shared_fs:
            continue
        if not is_local_host(node.host):
            continue
        if os.path.realpath(node.workdir) == master_workdir:
            raise ConfigError(
                f"Node {node.label} uses ssh to this machine but shares the "
                f"master's working directory ({config.workdir}). Remote slice "
                "cleanup would delete the master's own files. Give the node its "
                "own 'workdir' in the node config, or set 'transport: local'."
            )
```

**(b) A sync directory copied onto itself.** In `sync_data`, an rsync of
`/opt/pipeline/` to `user@127.0.0.1:/opt/pipeline/` is a directory copied over
itself with `--delete`. Skip it loudly:

```python
        if is_local_host(node.host) and os.path.realpath(path.rstrip("/")) == \
                os.path.realpath(path.rstrip("/")):
            reporter.warn(
                f"  ! skipping sync of {path} to {node.label}: the source and "
                "destination are the same directory on this machine"
            )
            continue
```

(The condition is trivially true for a local host because pybiogrid syncs a
path to the identical path; the point is to detect the local-host case and skip
rather than hand rsync a self-copy with `--delete`.)

## 5. `cli.py` — the new flags

```python
    cluster.add_argument(
        "--force-remote", action="store_true",
        help="use ssh for every node even if its hostname resolves to this "
             "machine (for testing a cluster on one host, or running as "
             "another user locally)",
    )
    scheduling.add_argument(
        "--stuck-min-finished", type=int, default=5, metavar="N",
        help="how many slices must finish before the stuck-job watchdog trusts "
             "the average runtime (default: 5)",
    )
```

and thread both into `config_from_args`.

## 6. `nodes.py` — make `label` unique when nodes differ only by port

The multihost cluster runs four containers reachable as `grid@127.0.0.1` on
ports 22201-22204. `ComputingNode.label` is just `user@host`, so all four
collapse to one key in `RunResult.per_node` and in the "Per-node distribution"
report — the distribution is unreportable, and any test of it is meaningless.
Include the port when one is given:

```python
    @property
    def label(self) -> str:
        options = list(self.ssh_options)
        if "-p" in options:
            port = options[options.index("-p") + 1]
            return f"{self.target}:{port}"
        return self.target
```

This also helps real clusters that front several hosts through one bastion
address on different ports.

## 7. `pyproject.toml` — register the marker and the new test paths

```toml
[tool.pytest.ini_options]
testpaths = ["tests"]
asyncio_mode = "auto"
markers = [
    "chaos: breaks nodes on purpose; makes the cluster briefly unusable",
]
```

Keep `pytest tests/` as the fast default: `tests/integration/` skips itself
unless it is root with sshd installed, and `tests/multihost/` skips itself
unless `PYBIOGRID_NODES` is set.
