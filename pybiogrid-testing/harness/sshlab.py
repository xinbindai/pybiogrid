"""A disposable SSH cluster on one machine, for integration-testing pybiogrid.

Starts N independent ``sshd`` instances, each on its own port, as its own Unix
user, with its own host key and its own work directory.  To pybiogrid they are
indistinguishable from N remote hosts: it really authenticates, really runs
``nproc`` over the wire, really rsyncs slice files, and really sees
``Permission denied`` or ``Connection refused`` when we break one on purpose.

This is deliberately *not* a mock.  The whole class of bug it exists to catch --
quoting that survives a local ``bash -c`` but not an ``ssh`` command string,
key and host-key options that work interactively but not under ``BatchMode``,
rsync transport strings, remote cleanup deleting the wrong file -- is invisible
to a fake.

What it still cannot catch, and what only genuine VMs will: a different OS or
OpenSSH version on the far side, a different CPU count per host, real network
latency, packet loss, MTU problems, partitions mid-transfer, and sshd settings
you do not control (``MaxSessions``, ``MaxStartups``, ``AllowUsers``, SELinux).
See ``tests/multihost/`` for the layer that does.

Requires: root (to create users and bind ports), ``sshd``, ``ssh``, ``rsync``.

One hard-won detail: ``sshd`` opens ``authorized_keys`` **as the target user**,
not as root, so every directory on the path to it must be traversable by that
user.  A pytest ``tmp_path`` (mode 0700, and often under a 0700 parent) fails
with nothing but "Permission denied (publickey)" on the client side -- the real
reason is only visible in ``sshd -d`` output.  Hence :func:`default_lab_root`
and the explicit traversability check in :meth:`SshLab.start`.
"""

from __future__ import annotations

import os
import shutil
import signal
import socket
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional, Sequence

LOOPBACK = "127.0.0.1"


def default_lab_root() -> Path:
    """A world-traversable scratch root (see the note about authorized_keys)."""
    return Path("/var/tmp") / f"pybiogrid-sshlab-{os.getpid()}"


class LabUnavailable(Exception):
    """Raised when this machine cannot host the lab (no sshd, not root, ...)."""


def lab_requirements() -> List[str]:
    """Reasons this machine cannot run the lab; empty list means it can."""
    problems: List[str] = []
    for binary in ("sshd", "ssh", "rsync", "ssh-keygen"):
        if shutil.which(binary) is None and not Path(f"/usr/sbin/{binary}").exists():
            problems.append(f"{binary} is not installed")
    if os.geteuid() != 0:
        problems.append("must run as root to create users and bind ports")
    return problems


@dataclass
class LabNode:
    """One fake host in the lab."""

    name: str
    user: str
    port: int
    home: Path
    workdir: Path
    config_path: Path
    pid: Optional[int] = None

    @property
    def ssh_options(self) -> List[str]:
        """Options pybiogrid should use to reach this node."""
        return ["-p", str(self.port), "-i", str(self.home / "client_key")]

    @property
    def target(self) -> str:
        return f"{self.user}@{LOOPBACK}"

    def node_entry(self, cores: int, key_path: Path) -> dict:
        """This node as a pybiogrid YAML/JSON node entry."""
        return {
            "host": LOOPBACK,
            "user": self.user,
            "cores": cores,
            "transport": "ssh",          # force the remote path despite loopback
            "workdir": str(self.workdir),  # keep hosts from sharing a directory
            "ssh_options": ["-p", str(self.port), "-i", str(key_path)],
        }


def untraversable_ancestors(path: Path) -> List[str]:
    """Directories on the way to ``path`` that a non-root user cannot enter."""
    blocked: List[str] = []
    current = Path(path).resolve()
    parts = [current] + list(current.parents)
    for directory in reversed(parts):
        if not directory.exists():
            continue
        if not (directory.stat().st_mode & 0o001):
            blocked.append(str(directory))
    return blocked


class SshLab:
    """Context manager owning a set of running ``sshd`` instances."""

    def __init__(self, root: Optional[Path] = None, base_port: int = 22100) -> None:
        self.root = Path(root) if root is not None else default_lab_root()
        self.base_port = base_port
        self.nodes: List[LabNode] = []
        self.client_key = self.root / "client_key"
        self._created_users: List[str] = []
        self._owns_root = root is None

    # -- lifecycle ---------------------------------------------------------
    def __enter__(self) -> "SshLab":
        return self

    def __exit__(self, *exc_info) -> None:
        self.stop()

    def start(self, names: Sequence[str]) -> List[LabNode]:
        """Create a user and start an sshd for each name in ``names``."""
        problems = lab_requirements()
        if problems:
            raise LabUnavailable("; ".join(problems))

        self.root.mkdir(parents=True, exist_ok=True)
        os.chmod(self.root, 0o755)
        blocked = untraversable_ancestors(self.root)
        if blocked:
            raise LabUnavailable(
                "sshd reads authorized_keys as the logging-in user, so the lab "
                "root must be traversable by non-root users. These directories "
                f"are not: {', '.join(blocked)}. Use default_lab_root() (under "
                "/var/tmp) rather than a pytest tmp_path."
            )
        # sshd refuses to start without its privilege-separation directory.
        Path("/run/sshd").mkdir(parents=True, exist_ok=True)
        os.chmod("/run/sshd", 0o755)

        if not self.client_key.exists():
            _keygen(self.client_key)

        for offset, name in enumerate(names):
            self.nodes.append(self._start_one(name, self.base_port + offset))
        return self.nodes

    def _start_one(self, name: str, port: int) -> LabNode:
        user = f"bg_{name}"[:31]
        home = self.root / name
        home.mkdir(parents=True, exist_ok=True)
        os.chmod(home, 0o755)

        self._ensure_user(user, home)

        # Per-node copies so each "host" has its own identity and directories.
        shutil.copy(self.client_key, home / "client_key")
        os.chmod(home / "client_key", 0o600)
        host_key = home / "host_key"
        if not host_key.exists():
            _keygen(host_key)

        ssh_dir = home / ".ssh"
        ssh_dir.mkdir(exist_ok=True)
        os.chmod(ssh_dir, 0o700)
        (ssh_dir / "authorized_keys").write_text(
            (self.client_key.with_suffix(".pub")).read_text(), encoding="utf-8"
        )
        os.chmod(ssh_dir / "authorized_keys", 0o600)

        workdir = home / "work"
        workdir.mkdir(exist_ok=True)
        os.chmod(workdir, 0o755)

        config_path = home / "sshd_config"
        config_path.write_text(
            "\n".join(
                [
                    f"Port {port}",
                    f"ListenAddress {LOOPBACK}",
                    f"HostKey {host_key}",
                    f"PidFile {home / 'sshd.pid'}",
                    f"AuthorizedKeysFile {ssh_dir / 'authorized_keys'}",
                    "PermitRootLogin prohibit-password",
                    "PasswordAuthentication no",
                    "KbdInteractiveAuthentication no",
                    "UsePAM no",
                    # The lab lives under /tmp with permissive parents.
                    "StrictModes no",
                    "LogLevel ERROR",
                    f"AllowUsers {user}",
                    "",
                ]
            ),
            encoding="utf-8",
        )

        _run(["chown", "-R", f"{user}:{user}", str(home)])
        subprocess.run(
            [_sshd(), "-f", str(config_path)], check=True, capture_output=True, text=True
        )
        _wait_for_port(port)

        pid = None
        pid_file = home / "sshd.pid"
        if pid_file.exists():
            pid = int(pid_file.read_text().strip())

        node = LabNode(
            name=name, user=user, port=port, home=home,
            workdir=workdir, config_path=config_path, pid=pid,
        )
        self._verify(node)
        return node

    def _ensure_user(self, user: str, home: Path) -> None:
        try:
            import pwd

            pwd.getpwnam(user)
            return
        except KeyError:
            pass
        _run(["useradd", "--no-create-home", "--home-dir", str(home),
              "--shell", "/bin/bash", user])
        # useradd leaves '!' in /etc/shadow, which some sshd builds treat as a
        # locked (therefore invalid) account when UsePAM is off.
        subprocess.run(["usermod", "-p", "*", user], capture_output=True)
        self._created_users.append(user)

    def _verify(self, node: LabNode) -> None:
        """Fail fast and loudly if a node is not actually reachable."""
        result = subprocess.run(
            self.ssh_argv(node) + ["echo", "ready"],
            capture_output=True, text=True, timeout=30,
        )
        if result.returncode != 0 or "ready" not in result.stdout:
            raise LabUnavailable(
                f"node {node.name} on port {node.port} is not reachable: "
                f"{result.stderr.strip() or result.stdout.strip()}"
            )

    def stop(self) -> None:
        for node in self.nodes:
            if node.pid:
                try:
                    os.kill(node.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
        self.nodes.clear()
        for user in self._created_users:
            subprocess.run(["userdel", user], capture_output=True)
        self._created_users.clear()
        if self._owns_root and self.root.exists():
            shutil.rmtree(self.root, ignore_errors=True)

    # -- helpers for tests -------------------------------------------------
    def ssh_argv(self, node: LabNode, *, key: Optional[Path] = None) -> List[str]:
        return [
            "ssh",
            "-q",
            "-o", "PasswordAuthentication=no",
            "-o", "StrictHostKeyChecking=no",
            "-o", "UserKnownHostsFile=/dev/null",
            "-o", "BatchMode=yes",
            "-p", str(node.port),
            "-i", str(key or node.home / "client_key"),
            node.target,
        ]

    def nodes_document(self, cores: int = 2) -> dict:
        """A pybiogrid node config describing the whole lab."""
        return {
            "nodes": [n.node_entry(cores, n.home / "client_key") for n in self.nodes]
        }

    def write_nodes_file(self, path: Path, cores: int = 2) -> Path:
        import json

        Path(path).write_text(json.dumps(self.nodes_document(cores), indent=2),
                              encoding="utf-8")
        return Path(path)

    def break_node(self, node: LabNode) -> None:
        """Kill a node's sshd so connections to it are refused."""
        if node.pid:
            try:
                os.kill(node.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            node.pid = None
        deadline = time.time() + 10
        while time.time() < deadline:
            if not _port_open(node.port):
                return
            time.sleep(0.1)


# -- small utilities --------------------------------------------------------

def _sshd() -> str:
    return shutil.which("sshd") or "/usr/sbin/sshd"


def _keygen(path: Path) -> None:
    _run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(path)])


def _run(argv: Sequence[str]) -> subprocess.CompletedProcess:
    result = subprocess.run(list(argv), capture_output=True, text=True)
    if result.returncode != 0:
        raise LabUnavailable(f"{' '.join(argv)} failed: {result.stderr.strip()}")
    return result


def _port_open(port: int, host: str = LOOPBACK) -> bool:
    with socket.socket() as sock:
        sock.settimeout(0.5)
        return sock.connect_ex((host, port)) == 0


def _wait_for_port(port: int, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if _port_open(port):
            return
        time.sleep(0.1)
    raise LabUnavailable(f"sshd never started listening on port {port}")
