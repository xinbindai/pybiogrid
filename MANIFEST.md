# MANIFEST — what is in this archive, and where it came from

```
pybiogrid-workspace/
  pybiogrid.code-workspace   VS Code workspace: both trees, test tasks
  AGENTS.md                  context for an AI assistant — read this first
  MANIFEST.md                this file
  pybiogrid/                 the package
  pybiogrid-testing/         the SSH and multi-host test layers
```

## Provenance — read before you overwrite anything

| Part | Where it came from | Verified |
|---|---|---|
| `pybiogrid/` (source + layer-1 tests + examples + README) | **Rebuilt from this conversation**, not copied from your disk — the cloud session's filesystem was replaced partway through and the original working copy did not survive | **92/92 tests pass, three consecutive runs, pyflakes clean** |
| `pybiogrid-testing/` | Produced in-session, carried over intact | harness verified by hand against real `sshd`; the 24 tests themselves have never executed |
| `AGENTS.md` | Written in-session | cross-references checked |

**If you have edited your own copy of `pybiogrid/`, keep yours.** The rebuild
reproduces the version delivered earlier in the chat; it cannot contain changes
you made afterwards. Diff before replacing:

```bash
diff -ru ~/project/pybiogrid pybiogrid-workspace/pybiogrid
```

The `pybiogrid-testing/` tree and `AGENTS.md` are safe to take as-is — nothing
in them existed in your copy before.

## First steps in VS Code

```bash
unzip pybiogrid-workspace.zip
cd pybiogrid-workspace
code pybiogrid.code-workspace
```

Then, in order:

1. **Run layer 1** — Terminal → Run Task → *layer 1: unit tests*, or
   `cd pybiogrid && python3 -m pytest tests -q`. Expect `92 passed` in ~8s.
   If this fails, something about your Python differs from mine (3.13 here;
   the package targets 3.9+) and nothing else is worth doing until it is green.
2. **Install editable** — Run Task → *install package (editable)*. Layer 2
   cannot import `pybiogrid` without this.
3. **Apply `pybiogrid-testing/PATCH.md`** — seven changes. Until they are in,
   `transport: ssh` in a node config is silently ignored, every lab node takes
   the local subprocess path, and the SSH tests exercise no SSH at all.
   Change 4 (the two self-overwrite guards) is the one not to skip: it prevents
   remote cleanup from deleting the master's own slice files.
4. **Run layer 2** — needs root and `openssh-server`. See
   `pybiogrid-testing/TESTING.md`.

## Honest status

Layer 1 is green and has been for every run. **Layers 2 and 3 have never been
executed against the package** — they are written, and their harness is proven,
but no test in them has passed yet. `AGENTS.md` §8 and §13 spell out exactly
what that leaves unverified. Treat the SSH path as unproven until layer 2 runs.
