# Deploying Maestro to an Ubuntu server

CI publishes the `maestro` binary as a GitHub Release on every version bump (`.github/workflows/ci.yml`). The
server is an Ubuntu box with Docker that pulls that binary and runs experiments — nothing on it needs the Rust
toolchain, only the prebuilt binary plus Docker.

## Prerequisites

- **Ubuntu 22.04 LTS or newer.** The release binary is built on `ubuntu-22.04` and dynamically linked; an older
  glibc/OpenSSL may not load it.
- **Docker Engine**, running, with your user in the `docker` group. Maestro drives every daemon (bitcoind, LND,
  CLN) as a container on the **host network**, so it needs a Linux host with a reachable Docker socket.
- **GitHub CLI (`gh`)**, authenticated, to fetch release binaries from this private repo.
- **Headroom for your topology.** Each node is its own LND/CLN container plus one shared bitcoind, so size CPU,
  RAM, and disk for the largest topology you intend to run, and apply the kernel tuning below (file-descriptor
  limit + reserved daemon ports).

## One-time machine setup

### 1. Docker

```bash
sudo apt-get update
sudo apt-get install -y docker.io
sudo usermod -aG docker "$USER"   # log out and back in for this to take effect
docker run --rm hello-world       # verify
```

For a newer Docker than Ubuntu ships, use Docker's official apt repo: <https://docs.docker.com/engine/install/ubuntu/>.

The `docker` group grants root-equivalent access (a member can gain root on the box via a container) — the accepted
trade-off for running `maestro` without sudo.

### 2. File-descriptor limit

Maestro raises its own soft limit to the hard cap at startup, so give the box a high hard limit — large runs open
thousands of sockets and otherwise hit `EMFILE`:

```bash
sudo tee /etc/security/limits.d/maestro.conf >/dev/null <<'EOF'
*  soft  nofile  1048576
*  hard  nofile  1048576
EOF
# log out and back in, then check: ulimit -Hn
```

### 3. Reserve the daemon ports

Maestro's daemons (bitcoind, LND, CLN) listen on fixed ports per node. Reserve those ranges so the kernel won't hand
them out as ephemeral ports and collide with a daemon's bind — without this, daemons crash on startup:

```bash
echo 'net.ipv4.ip_local_reserved_ports = 3010-3900,10009-10920,18080-18980,19735-20650,28332-28333,29735-30650' \
  | sudo tee /etc/sysctl.d/99-maestro.conf
sudo sysctl --system   # apply now
```

### 4. GitHub CLI (to fetch releases)

Install `gh` ([instructions](https://github.com/cli/cli/blob/trunk/docs/install_linux.md)) and authenticate to this
private repo:

```bash
gh auth login
```

## Deploy (and update) the binary

Pull the latest release and install it onto the `PATH`:

```bash
gh release download --repo Bitstreams/Maestro --pattern maestro -O /tmp/maestro
sudo install -m 0755 /tmp/maestro /usr/local/bin/maestro
maestro --version
```

To pin a specific build, pass its tag: `gh release download v<semver> --repo Bitstreams/Maestro --pattern maestro`.
Re-running these steps updates the box to a newer release.

## Run an experiment

```bash
maestro conduct path/to/experiment.yaml --dry-run   # validate experiment + topology, no Docker
maestro conduct path/to/experiment.yaml             # bring up the network and run
```

`topology.source` resolves next to the experiment YAML. Output lands in `./output/<experiment-name>/<utc-timestamp>/`.
The first run pulls the bitcoind/LND/CLN images (a few minutes); later runs reuse them. Experiment vocabulary lives
in [`EXPERIMENTS.md`](./EXPERIMENTS.md).
