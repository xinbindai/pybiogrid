"""Computing nodes: the machines that actually run the slices."""

from __future__ import annotations

import ipaddress
import shlex
import socket
from dataclasses import dataclass, field
from typing import List, Optional, Sequence

#: SSH options always applied, matching the Java ``MasterNode.ssh_params``.
DEFAULT_SSH_OPTIONS: tuple[str, ...] = (
    "-q",
    "-o",
    "PasswordAuthentication=no",
    "-o",
    "StrictHostKeyChecking=no",
    "-o",
    "UserKnownHostsFile=/dev/null",
)

LOCALHOST = "127.0.0.1"


@dataclass
class NodeSpec:
    """A node as written in the config file, before core detection."""

    host: str
    #: ``>= 1`` -> use exactly this many slots.
    #: ``0``    -> detect the host's core count and use all of it.
    #: ``0<x<1``-> detect, then use that fraction.
    cores: float = 0.0
    user: Optional[str] = None
    ssh_options: List[str] = field(default_factory=list)
    #: ``auto``  -> run locally when the host resolves to this machine, else ssh.
    #: ``ssh``   -> always use ssh, even to this machine (testing a cluster on one
    #:              host, or running as another local user).
    #: ``local`` -> never use ssh.
    transport: str = "auto"
    #: Overrides the global ``--workdir`` on this node.
    workdir: Optional[str] = None

    @classmethod
    def parse_host(cls, raw: str) -> tuple[Optional[str], str]:
        """Split ``user@host`` into ``(user, host)``."""
        if "@" in raw:
            user, _, host = raw.partition("@")
            return (user or None), host
        return None, raw


@dataclass
class ComputingNode:
    """A node with its resolved slot count and live scheduling state."""

    host: str
    slots: int
    workdir: str
    user: Optional[str] = None
    ssh_options: Sequence[str] = ()
    group_id: int = 0
    is_local: bool = False
    shared_fs: bool = False

    enabled: bool = True
    disabled_reason: str = ""
    #: Slices currently executing on this node.
    running: int = 0
    #: Slices ever handed to this node (the number the "even" assigner balances).
    assigned: int = 0
    completed: int = 0
    failures: int = 0
    consecutive_failures: int = 0

    # -- capacity ----------------------------------------------------------
    @property
    def free_slots(self) -> int:
        if not self.enabled:
            return 0
        return max(0, self.slots - self.running)

    @property
    def load(self) -> float:
        """Running slices per slot -- 0.0 idle, 1.0 saturated."""
        return self.running / self.slots if self.slots else 1.0

    def acquire(self) -> None:
        self.running += 1
        self.assigned += 1

    def release(self, ok: bool) -> None:
        self.running = max(0, self.running - 1)
        if ok:
            self.completed += 1
            self.consecutive_failures = 0
        else:
            self.failures += 1
            self.consecutive_failures += 1

    def disable(self, reason: str) -> None:
        self.enabled = False
        self.disabled_reason = reason

    # -- command construction ---------------------------------------------
    @property
    def target(self) -> str:
        """``user@host`` (or just ``host``) as SSH wants it."""
        return f"{self.user}@{self.host}" if self.user else self.host

    @property
    def label(self) -> str:
        """Display name; includes the ssh port so that nodes behind one address
        on different ports stay distinguishable in reports."""
        port = ssh_port(self.ssh_options)
        return f"{self.target}:{port}" if port else self.target

    def ssh_prefix(self) -> List[str]:
        """The ``ssh ...`` argv prefix, without the remote command."""
        return ["ssh", *self.ssh_options, self.target]

    def rsync_shell(self) -> str:
        """The value for ``rsync -e``: ssh plus its options, no target."""
        return " ".join(shlex.quote(part) for part in ["ssh", *self.ssh_options])

    def wrap(self, remote_command: str) -> List[str]:
        """Build the argv that runs ``remote_command`` on this node."""
        if self.is_local:
            return ["bash", "-c", remote_command]
        return [*self.ssh_prefix(), remote_command]

    def make_workdir_command(self) -> str:
        d = shlex.quote(self.workdir)
        return (
            f"tmpname={d}; "
            'if [ -e "$tmpname" ] && [ ! -d "$tmpname" ]; then rm -f "$tmpname"; fi; '
            'if [ ! -e "$tmpname" ]; then mkdir -p "$tmpname"; fi; '
            'if [ -d "$tmpname" ]; then echo exists; else exit 1; fi'
        )

    def delete_workdir_command(self) -> str:
        d = shlex.quote(self.workdir)
        return f'tmpname={d}; if [ -d "$tmpname" ]; then rm -rf "$tmpname"; fi'


def tie_to_connection(remote_command: str, cleanup: str = "") -> str:
    """Wrap a remote command so that it dies with its ssh connection.

    Killing the local ssh client does not stop the remote command: sshd just
    closes its pipes. So a background watcher reads the connection's stdin,
    which the master holds open (``Command(lifeline=True)``), and on end-of-file
    kills the process group. sshd starts every command in a session of its own,
    so that group is exactly this command and its children.

    The watcher arms only after reading the master's opening newline. If stdin
    is not connected (``ssh -n``), it exits instead of killing a healthy job.

    ``cleanup`` runs after the command; the command's exit code is preserved.
    POSIX sh only.
    """
    watcher = (
        "read -r __x || exit 0; while read -r __x; do :; done; "
        "trap '' TERM; kill -TERM 0; sleep 2; kill -KILL 0"
    )
    trailer = f"{cleanup}; " if cleanup else ""
    return (
        f"exec 3<&0; ( {watcher} ) <&3 >/dev/null 2>&1 & __w=$!; exec 3<&-; "
        f"{remote_command} </dev/null; __rc=$?; "
        f"kill $__w 2>/dev/null; {trailer}exit $__rc"
    )


def ssh_port(options: Sequence[str]) -> str:
    """The port ``ssh`` would take from ``-p N`` / ``-pN``, or ``""``.

    ssh honours the *first* ``-p`` it sees, so this does too.
    """
    for index, option in enumerate(options):
        if option == "-p":
            return options[index + 1] if index + 1 < len(options) else ""
        if option.startswith("-p"):
            return option[2:]
    return ""


def is_local_host(hostname: str) -> bool:
    """True when ``hostname`` resolves to an address of this machine."""
    host = hostname.split("@")[-1]
    if host in {"localhost", "127.0.0.1", "::1", ""}:
        return True
    try:
        addresses = {info[4][0] for info in socket.getaddrinfo(host, None)}
    except socket.gaierror:
        return False

    for address in addresses:
        try:
            if ipaddress.ip_address(address).is_loopback:
                return True
        except ValueError:
            continue

    local: set[str] = set()
    for name in {socket.gethostname(), socket.getfqdn()}:
        try:
            local |= {info[4][0] for info in socket.getaddrinfo(name, None)}
        except socket.gaierror:
            continue
    return bool(addresses & local)
