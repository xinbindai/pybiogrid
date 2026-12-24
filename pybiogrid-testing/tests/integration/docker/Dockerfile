# A disposable root environment for the layer-2 SSH lab, so that neither sudo
# nor an sshd is needed on the developer's machine. Source is mounted, not copied:
#
#   docker build -t pybiogrid-layer2 tests/integration/docker
#   docker run --rm --init -v "$REPO":/repo:ro pybiogrid-layer2
FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y \
        --no-install-recommends openssh-server openssh-client rsync procps \
        python3 python3-yaml python3-pytest python3-pytest-asyncio \
    && rm -rf /var/lib/apt/lists/* && mkdir -p /run/sshd
ENV PYTHONPATH=/repo/pybiogrid/src PYTHONDONTWRITEBYTECODE=1
WORKDIR /repo/pybiogrid-testing
ENTRYPOINT ["python3", "-m", "pytest", "-p", "no:cacheprovider"]
CMD ["tests/integration", "-v"]
