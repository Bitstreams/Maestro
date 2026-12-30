//! Image tags, network name, port allocator. Override via `HostConfig`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};

/// Names every container `maestro-<role>-<alias>`; the CLI's panic-cleanup path uses this prefix to find leftover
/// containers.
pub const CONTAINER_NAME_PREFIX: &str = "maestro-";

#[derive(Debug, Clone)]
pub struct HostConfig {
    pub bitcoind_image: String,
    pub cln_image: String,
    /// Default `v0.20.1-beta`: latest non-RC patch in the v0.20 series. LND's `-beta` is permanent (no 1.0 yet).
    pub lnd_image: String,
    /// LDK Server publishes no image; the default tag names one built locally from its source. See README.
    pub ldk_image: String,
    /// Containers resolve each other by alias on this network.
    pub network_name: String,
    pub bitcoind_rpc_base_port: u16,
    pub bitcoind_zmq_block_base_port: u16,
    pub bitcoind_zmq_tx_base_port: u16,
    pub cln_rest_base_port: u16,
    pub cln_p2p_base_port: u16,
    pub lnd_rest_base_port: u16,
    pub lnd_grpc_base_port: u16,
    /// Far from `cln_p2p_base_port` so each impl's allocator can grow into thousands without colliding. (Previously
    /// 19736 → CLN #2 and LND #1 both bound 19736.)
    pub lnd_p2p_base_port: u16,
    pub ldk_grpc_base_port: u16,
    pub ldk_p2p_base_port: u16,
    pub bitcoind_rpc_user: String,
    pub bitcoind_rpc_password: String,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            bitcoind_image: "bitcoin/bitcoin:27.0".into(),
            cln_image: "elementsproject/lightningd:v25.05".into(),
            lnd_image: "lightninglabs/lnd:v0.20.1-beta".into(),
            ldk_image: "ldk-server:3dd35e8".into(),
            network_name: format!(
                "{CONTAINER_NAME_PREFIX}{}",
                std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
            ),
            bitcoind_rpc_base_port: 18443,
            bitcoind_zmq_block_base_port: 28332,
            bitcoind_zmq_tx_base_port: 28333,
            cln_rest_base_port: 3010,
            cln_p2p_base_port: 19735,
            lnd_rest_base_port: 18080,
            lnd_grpc_base_port: 10009,
            lnd_p2p_base_port: 29735,
            ldk_grpc_base_port: 13536,
            ldk_p2p_base_port: 23735,
            bitcoind_rpc_user: "maestro".into(),
            bitcoind_rpc_password: "maestro".into(),
        }
    }
}

/// `Arc<AtomicU16>`-backed; cheap to clone, shared across threads.
#[derive(Debug, Clone)]
pub struct PortAllocator {
    next: Arc<AtomicU16>,
}

impl PortAllocator {
    pub fn new(base: u16) -> Self {
        Self { next: Arc::new(AtomicU16::new(base)) }
    }

    pub fn next(&self) -> u16 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns the next port that is not currently bound. Probes `0.0.0.0` to match the address the container runtime
    /// binds — a loopback-only check misses reservations held on `0.0.0.0` by another interface (notably Docker
    /// Desktop's vpnkit on macOS, which leaks them from forcefully-removed containers). The 20ms re-bind closes most of
    /// the TOCTOU window before the runtime takes over.
    pub fn next_free(&self) -> u16 {
        loop {
            let p = self.next.fetch_add(1, Ordering::Relaxed);
            if std::net::TcpListener::bind(("0.0.0.0", p)).is_err() {
                continue;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
            if std::net::TcpListener::bind(("0.0.0.0", p)).is_ok() {
                return p;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocator_increments_monotonically() {
        let a = PortAllocator::new(10);
        assert_eq!(a.next(), 10);
        assert_eq!(a.next(), 11);
        assert_eq!(a.next(), 12);
    }

    #[test]
    fn allocator_clone_shares_state() {
        let a = PortAllocator::new(100);
        let b = a.clone();
        assert_eq!(a.next(), 100);
        assert_eq!(b.next(), 101);
        assert_eq!(a.next(), 102);
    }

    #[test]
    fn host_config_default_values() {
        let c = HostConfig::default();
        assert!(c.bitcoind_image.starts_with("bitcoin/bitcoin:"));
        assert!(c.cln_image.starts_with("elementsproject/lightningd:"));
        assert!(c.lnd_image.starts_with("lightninglabs/lnd:"));
        assert!(c.ldk_image.starts_with("ldk-server:"));
        assert_eq!(c.bitcoind_rpc_base_port, 18443);
    }

    /// Allocate enough ports to cover the project's 1000-node target (each node needs p2p + rest/grpc; budget headroom
    /// for both implementations). 5000 allocations from a realistic base should give monotonic, unique ports with no
    /// u16 wraparound.
    #[test]
    fn allocator_scales_to_thousand_node_target() {
        use std::collections::HashSet;

        const BASE: u16 = 20_000;
        const COUNT: usize = 5_000;

        let a = PortAllocator::new(BASE);
        let mut seen: HashSet<u16> = HashSet::with_capacity(COUNT);
        let mut prev: Option<u16> = None;
        for _ in 0..COUNT {
            let p = a.next();
            assert!(seen.insert(p), "duplicate port `{p}` allocated");
            if let Some(prev) = prev {
                assert!(p > prev, "non-monotonic: {prev} then {p}");
            }
            prev = Some(p);
        }
        assert_eq!(seen.len(), COUNT);
        assert_eq!(*seen.iter().min().unwrap(), BASE);
        assert_eq!(*seen.iter().max().unwrap(), BASE + (COUNT as u16) - 1);
    }

    /// Concurrent `next()` from many threads must still yield unique ports. At scale, CLN and LND factories provision in
    /// parallel from clones of the same allocator; the AtomicU16 fetch_add guarantees uniqueness — this test pins that
    /// guarantee against regression.
    #[test]
    fn allocator_concurrent_calls_yield_unique_ports() {
        use std::collections::HashSet;
        use std::sync::Mutex;
        use std::thread;

        const THREADS: usize = 16;
        const PER_THREAD: usize = 250;

        let a = PortAllocator::new(30_000);
        let collected: Arc<Mutex<Vec<u16>>> = Arc::new(Mutex::new(Vec::with_capacity(THREADS * PER_THREAD)));

        let mut handles = Vec::with_capacity(THREADS);
        for _ in 0..THREADS {
            let a = a.clone();
            let collected = Arc::clone(&collected);
            handles.push(thread::spawn(move || {
                let mut local = Vec::with_capacity(PER_THREAD);
                for _ in 0..PER_THREAD {
                    local.push(a.next());
                }
                collected.lock().unwrap().extend(local);
            }));
        }
        for h in handles {
            h.join().expect("worker thread panicked");
        }

        let collected = collected.lock().unwrap();
        let unique: HashSet<u16> = collected.iter().copied().collect();
        assert_eq!(unique.len(), collected.len(), "concurrent allocator produced duplicates");
        assert_eq!(collected.len(), THREADS * PER_THREAD);
    }
}
