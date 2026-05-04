use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha20Rng;

/// Per-consumer RNG seeded by `BLAKE3(master || path)`. Path-based, so
/// renaming or restructuring tasks does reseed — known tradeoff.
#[derive(Debug, Clone, Copy)]
pub struct SeedRegistry {
    master: u64,
}

impl SeedRegistry {
    pub fn new(master: u64) -> Self {
        Self { master }
    }

    pub fn rng_for(&self, path: &str) -> impl RngCore + use<> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&self.master.to_le_bytes());
        hasher.update(path.as_bytes());
        let mut seed = [0u8; 32];
        hasher.finalize_xof().fill(&mut seed);
        ChaCha20Rng::from_seed(seed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::Rng;

    #[test]
    fn same_master_same_path_is_deterministic() {
        let r1 = SeedRegistry::new(42);
        let r2 = SeedRegistry::new(42);
        let mut a = r1.rng_for("run.tasks.warmup.amount");
        let mut b = r2.rng_for("run.tasks.warmup.amount");
        for _ in 0..10 {
            assert_eq!(a.r#gen::<u64>(), b.r#gen::<u64>());
        }
    }

    #[test]
    fn different_paths_diverge() {
        let r = SeedRegistry::new(42);
        let mut a = r.rng_for("run.tasks.warmup.amount");
        let mut b = r.rng_for("run.tasks.cooldown.amount");
        // BLAKE3 collision odds — basically never.
        assert_ne!(a.r#gen::<u64>(), b.r#gen::<u64>());
    }

    #[test]
    fn different_masters_diverge() {
        let r1 = SeedRegistry::new(42);
        let r2 = SeedRegistry::new(43);
        let mut a = r1.rng_for("x");
        let mut b = r2.rng_for("x");
        assert_ne!(a.r#gen::<u64>(), b.r#gen::<u64>());
    }
}
