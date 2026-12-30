# Deploying Maestro to an Ubuntu server

CI publishes the `maestro` binary as a GitHub Release on every version bump (`.github/workflows/ci.yml`). The
server is an Ubuntu box with Docker that pulls that binary and runs experiments — nothing on it needs the Rust
toolchain, only the prebuilt binary plus Docker.

## Prerequisites

- **Ubuntu 22.04 LTS or newer.** The release binary is built on `ubuntu-22.04` and dynamically linked; an older
  glibc/OpenSSL may not load it.
- **Docker Engine**, running, with your user in the `docker` group. Maestro drives every daemon (bitcoind, LND,
  CLN, LDK) as a container on the **host network**, so it needs a Linux host with a reachable Docker socket.
- **GitHub CLI (`gh`)**, authenticated, to fetch release binaries from this private repo.
- **Headroom for your topology.** Each node is its own LND/CLN/LDK container plus one shared bitcoind, so size CPU,
  RAM, and disk for the largest topology you intend to run — RAM especially, since the Docker data root rides in a
  `tmpfs` (below) — and apply the host tuning below (data-root `tmpfs`, file-descriptor limit, reserved daemon ports).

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

### 2. Back Docker's data root with tmpfs

Every node is a container with its own writable layer and anonymous volume under Docker's data root (`/var/lib/docker`).
A large topology creates them all at once, then the daemons sync blocks and write their channel databases concurrently —
that many daemons `fsync`-ing one disk saturates its IOPS and stalls bring-up, surfacing as readiness-probe and RPC
timeouts. Back the data root with a RAM-backed `tmpfs` so that I/O never reaches the disk:

```bash
sudo systemctl stop docker docker.socket
echo 'tmpfs /var/lib/docker tmpfs rw,size=48G 0 0' | sudo tee -a /etc/fstab
sudo mount /var/lib/docker
sudo systemctl start docker
findmnt /var/lib/docker      # FSTYPE should read tmpfs
docker run --rm hello-world  # dockerd healthy on the new root
```

Regtest state is disposable and each run is self-contained, so the volatility is harmless — but mind two things. The
`tmpfs` must be mounted **before** `dockerd` starts; the `/etc/fstab` entry handles that on every boot. And it lives in
RAM: size it (the `size=` above) to hold the image layers (a few GB) plus every node's daemon state, and keep it within
physical RAM — a `tmpfs` that spills to swap defeats the point, and one that fills gives daemons `ENOSPC` and fails
bring-up. The images vanish with it on reboot, so the next run re-pulls them; a locally built LDK image has to be
built again.

### 3. File-descriptor limit

Maestro raises its own soft limit to the hard cap at startup, so give the box a high hard limit — large runs open
thousands of sockets and otherwise hit `EMFILE`:

```bash
sudo tee /etc/security/limits.d/maestro.conf >/dev/null <<'EOF'
*  soft  nofile  1048576
*  hard  nofile  1048576
EOF
# log out and back in, then check: ulimit -Hn
```

### 4. Reserve the daemon ports

Maestro's daemons (bitcoind, LND, CLN, LDK) listen on fixed ports per node. Reserve those ranges so the kernel won't hand
them out as ephemeral ports and collide with a daemon's bind — without this, daemons crash on startup:

```bash
echo 'net.ipv4.ip_local_reserved_ports = 3010-3900,10009-10920,13536-14450,18080-18980,19735-20650,23735-24650,28332-28333,29735-30650' \
  | sudo tee /etc/sysctl.d/99-maestro.conf
sudo sysctl --system   # apply now
```

### 5. GitHub CLI (to fetch releases)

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
The first run pulls the bitcoind/LND/CLN images (a few minutes); later runs reuse them. The LDK image is not pulled:
build it first (see the README) if the topology has `ldk` nodes. Experiment vocabulary lives
in [`EXPERIMENTS.md`](./EXPERIMENTS.md).
