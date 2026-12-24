#!/bin/sh
# Install the public key mounted at /authorized_keys, then run sshd in the
# foreground. Deliberately POSIX sh: this script also runs on Alpine.
set -eu

if [ -f /authorized_keys ]; then
    install -o "$NODE_USER" -g "$NODE_USER" -m 600 \
        /authorized_keys "/home/$NODE_USER/.ssh/authorized_keys"
fi

# Fake a specific core count so the test matrix can build a heterogeneous
# cluster out of identical containers: pybiogrid asks `nproc`, so shadow it.
if [ -n "${PYBIOGRID_CORES:-}" ]; then
    printf '#!/bin/sh\necho %s\n' "$PYBIOGRID_CORES" > /usr/local/bin/nproc
    chmod +x /usr/local/bin/nproc
fi

mkdir -p /run/sshd
exec /usr/sbin/sshd -D -e \
    -o PermitRootLogin=no \
    -o PasswordAuthentication=no \
    -o KbdInteractiveAuthentication=no \
    -o UseDNS=no
