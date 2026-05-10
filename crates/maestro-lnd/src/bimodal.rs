//! Local port of LND's bimodal probability estimator.
//!
//! Source: `routing/probability_bimodal.go` at `lightningnetwork/lnd@v0.20.1-beta`, vendored at
//! [`probability_bimodal.go`](../vendor/probability_bimodal.go) for review provenance. See LND issue
//! <https://github.com/lightningnetwork/lnd/issues/5988#issuecomment-1131234858> and `docs/SPEC.md` §10.3.
//!
//! Constants match LND defaults: scale = 300,000 sat, decay time = 7 days.

#[derive(Debug, Clone, Copy)]
pub struct BimodalParams {
    /// Scale of the bimodal density (msat). Controls how quickly the density's "ends" decay into the channel.
    pub scale_msat: u64,
    /// Time constant for observation decay (seconds). Success/fail amounts attenuate toward neutral over this scale.
    pub decay_time_seconds: u64,
}

impl Default for BimodalParams {
    fn default() -> Self {
        // LND's DefaultBimodalScaleMsat = 300_000_000 (300 ksat); DefaultBimodalDecayTime = 7 * 24h.
        Self { scale_msat: 300_000_000, decay_time_seconds: 7 * 24 * 3600 }
    }
}

/// One node-pair's Mission Control history. `None` indicates "no observation"; the daemon may serialize
/// zero amounts/times for never-observed pairs (handled at the parsing layer in `snapshot.rs`).
#[derive(Debug, Clone, Copy, Default)]
pub struct PairHistory {
    pub success_amount: Option<u64>,
    pub success_time: Option<u64>,
    pub failure_amount: Option<u64>,
    pub failure_time: Option<u64>,
}

/// `P(success | amount)` for one directed edge, given the observer's MC history for that pair and the edge's
/// capacity. `now_seconds` is unix-time at evaluation (passed explicitly so tests stay deterministic).
///
/// Only the **direct per-pair probability** is ported. LND's `BimodalEstimator` also has a `node_weight` reputation
/// blend for route scoring; that's a pathfinder adjustment, not the daemon's belief about a specific edge's
/// liquidity — the snapshot cares about the latter.
pub fn direct_probability(
    history: PairHistory,
    amount: u64,
    capacity: u64,
    now_seconds: u64,
    params: BimodalParams,
) -> f64 {
    // Start with the un-probed bounds: we know we can send 0 and we know we can't send full capacity.
    let mut effective_success = 0u64;
    let mut effective_fail = capacity;

    if let (Some(success_amount), Some(success_time)) = (history.success_amount, history.success_time) {
        effective_success = can_send(success_amount, now_seconds, success_time, params.decay_time_seconds);
    }
    if let (Some(failure_amount), Some(failure_time)) = (history.failure_amount, history.failure_time) {
        effective_fail = cannot_send(failure_amount, capacity, now_seconds, failure_time, params.decay_time_seconds);
    }

    probability_formula(capacity, effective_success, effective_fail, amount, params.scale_msat)
}

/// Time-decay of an observed success: `factor * success_amount` where `factor = exp(-age / decay)`. Mirrors
/// `canSend` in the Go source. Approaches 0 as age grows past `decay_time` (we forget that the success happened).
fn can_send(success_amount: u64, now_seconds: u64, success_time_seconds: u64, decay_time_seconds: u64) -> u64 {
    if decay_time_seconds == 0 {
        return 0;
    }
    let age = now_seconds.saturating_sub(success_time_seconds);
    let factor = (-(age as f64) / decay_time_seconds as f64).exp();
    (factor * success_amount as f64) as u64
}

/// Time-decay of an observed failure: `capacity - factor * (capacity - failure_amount)`. Mirrors `cannotSend` in
/// the Go source. Approaches `capacity` as age grows past `decay_time` (we forget that the failure happened).
fn cannot_send(
    failure_amount: u64,
    capacity: u64,
    now_seconds: u64,
    failure_time_seconds: u64,
    decay_time_seconds: u64,
) -> u64 {
    let clamped_fail = failure_amount.min(capacity);
    if decay_time_seconds == 0 {
        return capacity;
    }
    let age = now_seconds.saturating_sub(failure_time_seconds);
    let factor = (-(age as f64) / decay_time_seconds as f64).exp();
    let gap = (capacity - clamped_fail) as f64;
    let decayed_gap = factor * gap;
    capacity.saturating_sub(decayed_gap as u64)
}

/// Antiderivative of the (s-less) normalized bimodal density at `x`. The `s` prefactors cancel between the
/// primitive and the normalization, so they're dropped from both. Matches the Go source's `primitive` method.
fn primitive(capacity: f64, x: f64, scale: f64) -> f64 {
    let ecs = (-capacity / scale).exp();
    // Normalization (with the `s` prefactor cancelled): -2*e^(-c/s) + 2 + 1/s.
    let norm = -2.0 * ecs + 2.0 + 1.0 / scale;
    let excs = ((x - capacity) / scale).exp();
    let exs = (-x / scale).exp();
    (-exs + excs + x / (capacity * scale)) / norm
}

/// Definite integral of the normalized bimodal density over `[lower, upper]`.
fn integral(capacity: f64, lower: f64, upper: f64, scale: f64) -> f64 {
    if lower < 0.0 || lower > upper {
        return 0.0;
    }
    primitive(capacity, upper, scale) - primitive(capacity, lower, scale)
}

/// `P(success | amount)` given capacity and decayed success/fail bounds. Mirrors `probabilityFormula` in the Go
/// source including its edge-case handling for inconsistent / out-of-range bounds.
fn probability_formula(capacity: u64, success_amount: u64, fail_amount: u64, amount: u64, scale: u64) -> f64 {
    if capacity == 0 {
        return 0.0;
    }
    if amount > capacity {
        return 0.0;
    }

    let cap = capacity as f64;
    let mut success = success_amount as f64;
    let mut fail = fail_amount as f64;
    let amt = amount as f64;
    let s = scale as f64;

    // Inconsistent history: discard learning, fall back to (0, capacity).
    if fail <= success {
        success = 0.0;
        fail = cap;
    }
    // Stale success that exceeds the current capacity (e.g. parallel-channel close shrank effective capacity).
    if success >= cap {
        success = cap - 1.0;
        fail = cap;
    }
    if fail > cap {
        fail = cap;
    }

    if amt >= fail {
        return 0.0;
    }
    if amt <= success {
        return 1.0;
    }

    let numerator = integral(cap, amt, fail, s);
    if numerator.is_nan() {
        return 0.0;
    }
    let renorm = integral(cap, success, fail, s);
    if renorm.is_nan() || renorm == 0.0 {
        return 0.0;
    }

    let prob = numerator / renorm;
    if prob > 1.0 {
        1.0
    } else if prob < 0.0 {
        0.0
    } else {
        prob
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Used across reference-vector tests. All test capacities/scales are small for hand-walkable arithmetic.
    fn params_small_scale() -> BimodalParams {
        BimodalParams { scale_msat: 300, decay_time_seconds: 1000 }
    }

    fn no_history() -> PairHistory {
        PairHistory::default()
    }

    // ---- Edge-case correctness (mirrors Go source's special branches) -----

    #[test]
    fn amount_above_capacity_returns_zero() {
        let p = direct_probability(no_history(), 1500, 1000, 0, params_small_scale());
        assert_eq!(p, 0.0);
    }

    #[test]
    fn zero_capacity_returns_zero() {
        let p = direct_probability(no_history(), 100, 0, 0, params_small_scale());
        assert_eq!(p, 0.0);
    }

    #[test]
    fn amount_below_decayed_success_returns_one() {
        // Fresh success at 500 → effective success = 500 (decay factor = 1 at age=0). Amount 100 ≤ 500.
        let h = PairHistory { success_amount: Some(500), success_time: Some(1000), ..Default::default() };
        let p = direct_probability(h, 100, 1000, 1000, params_small_scale());
        assert_eq!(p, 1.0);
    }

    #[test]
    fn amount_at_or_above_decayed_failure_returns_zero() {
        // Fresh failure at 600 → effective fail = 600. Amount 600 ≥ 600.
        let h = PairHistory { failure_amount: Some(600), failure_time: Some(1000), ..Default::default() };
        let p = direct_probability(h, 600, 1000, 1000, params_small_scale());
        assert_eq!(p, 0.0);
        let p = direct_probability(h, 700, 1000, 1000, params_small_scale());
        assert_eq!(p, 0.0);
    }

    // ---- Hand-derived reference values from the Go formula ---------------
    //
    // I hand-walked the primitive / integral arithmetic for capacity=1000, scale=300 and these test cases,
    // expecting agreement with the LND v0.20.1-beta implementation to ~3 decimal places. Loose tolerance leaves
    // room for float ordering differences without losing detection of a real porting error.

    #[test]
    fn unprobed_amount_one_msat_high_probability() {
        // capacity 1000, scale 300, no history. P(1) is dominated by the e^(-x/s) peak at x=0 (most liquidity
        // probably down at the low end where amount=1 is trivially satisfiable). Expected ≈ 0.998.
        let p = direct_probability(no_history(), 1, 1000, 0, params_small_scale());
        assert!((p - 0.998).abs() < 0.01, "got {p}");
    }

    #[test]
    fn unprobed_midpoint_about_half() {
        // capacity 1000, scale 300, no history, amount = 500 (channel midpoint). The two end-peaks balance and
        // the integral over [500, 1000] is half of the full norm.
        let p = direct_probability(no_history(), 500, 1000, 0, params_small_scale());
        assert!((p - 0.5).abs() < 0.005, "got {p}");
    }

    #[test]
    fn unprobed_three_tenths_above_half() {
        // capacity 1000, scale 300, no history, amount = 300. Expected ≈ 0.64.
        let p = direct_probability(no_history(), 300, 1000, 0, params_small_scale());
        assert!((p - 0.64).abs() < 0.01, "got {p}");
    }

    #[test]
    fn fresh_success_at_300_lifts_p_at_500() {
        // Fresh success at 300, no failure: posterior support is [300, 1000]. P(500) > prior-at-500 (=0.5).
        let h = PairHistory { success_amount: Some(300), success_time: Some(1000), ..Default::default() };
        let p = direct_probability(h, 500, 1000, 1000, params_small_scale());
        // Hand-walked ≈ 0.78.
        assert!((p - 0.78).abs() < 0.01, "got {p}");
    }

    #[test]
    fn fresh_failure_at_600_drops_p_at_500() {
        // Fresh failure at 600, no success: posterior support is [0, 600]. P(500) < prior-at-500.
        let h = PairHistory { failure_amount: Some(600), failure_time: Some(1000), ..Default::default() };
        let p = direct_probability(h, 500, 1000, 1000, params_small_scale());
        // Hand-walked ≈ 0.12. (Five-sixths of the prior mass sits below 500 in the truncated [0, 600] support.)
        assert!((p - 0.12).abs() < 0.02, "got {p}");
    }

    // ---- Decay behavior ---------------------------------------------------

    #[test]
    fn success_decays_back_toward_prior_over_time() {
        // Same fresh success at 300 → P(500) ≈ 0.78. Wait one decay constant; success amount decays by factor
        // 1/e to ~110, so posterior support is [110, 1000] and P(500) sits closer to the prior 0.5.
        let h = PairHistory { success_amount: Some(300), success_time: Some(1000), ..Default::default() };
        let params = params_small_scale();
        let fresh = direct_probability(h, 500, 1000, 1000, params); // age = 0
        let aged = direct_probability(h, 500, 1000, 1000 + params.decay_time_seconds, params); // age = 1 decay
        assert!(aged < fresh, "aged {aged} not lower than fresh {fresh}");
        assert!(aged > 0.5, "aged {aged} should still beat the prior at 500");

        // After many decay constants, success info essentially gone → P(500) ≈ 0.5 (no-history prior).
        let very_old =
            direct_probability(h, 500, 1000, 1000 + 100 * params.decay_time_seconds, params);
        assert!((very_old - 0.5).abs() < 0.01, "got {very_old}");
    }

    #[test]
    fn failure_decays_back_toward_prior_over_time() {
        let h = PairHistory { failure_amount: Some(600), failure_time: Some(1000), ..Default::default() };
        let params = params_small_scale();
        let fresh = direct_probability(h, 500, 1000, 1000, params);
        let very_old =
            direct_probability(h, 500, 1000, 1000 + 100 * params.decay_time_seconds, params);
        assert!(very_old > fresh, "very_old {very_old} should be higher than fresh {fresh}");
        assert!((very_old - 0.5).abs() < 0.01, "got {very_old}");
    }

    // ---- Structural properties --------------------------------------------

    #[test]
    fn monotonically_non_increasing_in_amount() {
        let h = PairHistory {
            success_amount: Some(100),
            success_time: Some(1000),
            failure_amount: Some(900),
            failure_time: Some(1000),
        };
        let params = params_small_scale();
        let mut previous = f64::INFINITY;
        for amount in [1u64, 50, 100, 200, 500, 800, 899, 900, 950, 1000] {
            let p = direct_probability(h, amount, 1000, 1000, params);
            assert!(p <= previous + 1e-9, "P({amount}) = {p} > previous {previous}");
            previous = p;
        }
    }

    #[test]
    fn inconsistent_history_falls_back_to_unprobed() {
        // failure_amount ≤ success_amount → Go formula resets bounds to (0, capacity) and returns the unprobed
        // probability. Verify by matching the no-history P at the same amount.
        let h = PairHistory {
            success_amount: Some(500),
            success_time: Some(1000),
            failure_amount: Some(300),
            failure_time: Some(1000),
        };
        let params = params_small_scale();
        let inconsistent = direct_probability(h, 700, 1000, 1000, params);
        let unprobed = direct_probability(no_history(), 700, 1000, 1000, params);
        assert!((inconsistent - unprobed).abs() < 1e-9, "inconsistent {inconsistent} != unprobed {unprobed}");
    }

    #[test]
    fn stale_success_above_capacity_falls_back_to_unprobed() {
        // success_amount > capacity (e.g. parallel-channel close shrank effective capacity) with no failure
        // history. `effective_fail = capacity` from the no-history path; `effective_success > capacity` from
        // can_send. In `probability_formula`, the `fail <= success` branch fires FIRST, resetting bounds to
        // (0, capacity) — i.e. we drop the inconsistent history and compute the unprobed prior. The Go source's
        // `success >= capacity` branch is dead code under our plumbing because the reset already cleared success.
        let h = PairHistory { success_amount: Some(2000), success_time: Some(1000), ..Default::default() };
        let params = params_small_scale();
        let stale = direct_probability(h, 500, 1000, 1000, params);
        let unprobed = direct_probability(no_history(), 500, 1000, 1000, params);
        assert!((stale - unprobed).abs() < 1e-9, "stale {stale} != unprobed {unprobed}");
    }

    #[test]
    fn no_history_at_capacity_returns_zero() {
        let p = direct_probability(no_history(), 1000, 1000, 0, params_small_scale());
        assert_eq!(p, 0.0);
    }
}
