use rand::Rng;
use rand_distr::{Distribution as RandDist, LogNormal, Normal, Uniform};
use serde::{Deserialize, Serialize};

use crate::validate::ValidationErrors;

/// Externally tagged in YAML — the variant name is the key, with parameters as a sub-map:
///
/// ```yaml
/// log_normal:
///   mu: 16.1
///   sigma: 0.5
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Distribution {
    Constant(f64),
    Normal { mean: f64, std_dev: f64 },
    LogNormal { mu: f64, sigma: f64 },
    Uniform { min: f64, max: f64 },
}

impl Distribution {
    /// Raw draws — caller clamps if positivity is required.
    pub fn sample<R: Rng + ?Sized>(&self, rng: &mut R) -> f64 {
        match self {
            Distribution::Constant(v) => *v,
            Distribution::Normal { mean, std_dev } => Normal::new(*mean, *std_dev).expect("validated").sample(rng),
            Distribution::LogNormal { mu, sigma } => LogNormal::new(*mu, *sigma).expect("validated").sample(rng),
            Distribution::Uniform { min, max } => Uniform::new(*min, *max).sample(rng),
        }
    }

    /// Catches NaN/inf, non-positive std_dev, inverted ranges. Caller-context positivity (e.g. "must be positive
    /// because it's an amount") is separate.
    pub(crate) fn validate(&self, errs: &mut ValidationErrors, path: &str) {
        match self {
            Distribution::Constant(v) => {
                if !v.is_finite() {
                    errs.push(format!("{path}: constant must be a finite number, got {v}"));
                }
            }
            Distribution::Normal { mean, std_dev } => {
                if !mean.is_finite() {
                    errs.push(format!("{path}: normal.mean must be finite, got {mean}"));
                }
                if !std_dev.is_finite() || *std_dev <= 0.0 {
                    errs.push(format!("{path}: normal.std_dev must be finite and positive, got {std_dev}"));
                }
            }
            Distribution::LogNormal { mu, sigma } => {
                if !mu.is_finite() {
                    errs.push(format!("{path}: log_normal.mu must be finite, got {mu}"));
                }
                if !sigma.is_finite() || *sigma <= 0.0 {
                    errs.push(format!("{path}: log_normal.sigma must be finite and positive, got {sigma}"));
                }
            }
            Distribution::Uniform { min, max } => {
                if !min.is_finite() {
                    errs.push(format!("{path}: uniform.min must be finite, got {min}"));
                }
                if !max.is_finite() {
                    errs.push(format!("{path}: uniform.max must be finite, got {max}"));
                }
                if min.is_finite() && max.is_finite() && min >= max {
                    errs.push(format!("{path}: uniform.min ({min}) must be less than uniform.max ({max})"));
                }
            }
        }
    }

    pub fn is_positive_only(&self) -> bool {
        match self {
            Distribution::Constant(v) => *v > 0.0,
            Distribution::Normal { .. } => false,
            Distribution::LogNormal { .. } => true,
            Distribution::Uniform { min, .. } => *min > 0.0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;
    use rand_chacha::ChaCha20Rng;

    #[test]
    fn parses_constant() {
        let d: Distribution = crate::test_support::parse_yaml("constant: 5.0\n").unwrap();
        assert_eq!(d, Distribution::Constant(5.0));
    }

    #[test]
    fn parses_log_normal() {
        let d: Distribution = crate::test_support::parse_yaml("log_normal:\n  mu: 16.1\n  sigma: 0.5\n").unwrap();
        assert_eq!(d, Distribution::LogNormal { mu: 16.1, sigma: 0.5 });
    }

    #[test]
    fn parses_uniform() {
        let d: Distribution = crate::test_support::parse_yaml("uniform:\n  min: 0\n  max: 10\n").unwrap();
        assert_eq!(d, Distribution::Uniform { min: 0.0, max: 10.0 });
    }

    #[test]
    fn rejects_unknown_variant() {
        assert!(crate::test_support::parse_yaml::<Distribution>("pareto:\n  a: 1\n").is_err());
    }

    #[test]
    fn validate_catches_negative_std_dev() {
        let d = Distribution::Normal { mean: 0.0, std_dev: -1.0 };
        let mut errs = ValidationErrors::new();
        d.validate(&mut errs, "amount");
        assert_eq!(errs.errors.len(), 1);
    }

    #[test]
    fn validate_catches_inverted_uniform() {
        let d = Distribution::Uniform { min: 10.0, max: 5.0 };
        let mut errs = ValidationErrors::new();
        d.validate(&mut errs, "amount");
        assert_eq!(errs.errors.len(), 1);
    }

    #[test]
    fn validate_catches_nan() {
        let d = Distribution::Constant(f64::NAN);
        let mut errs = ValidationErrors::new();
        d.validate(&mut errs, "amount");
        assert_eq!(errs.errors.len(), 1);
    }

    #[test]
    fn sample_from_constant_is_constant() {
        let d = Distribution::Constant(3.14);
        let mut rng = ChaCha20Rng::seed_from_u64(0);
        for _ in 0..5 {
            assert_eq!(d.sample(&mut rng), 3.14);
        }
    }

    #[test]
    fn sample_from_uniform_in_range() {
        let d = Distribution::Uniform { min: 0.0, max: 1.0 };
        let mut rng = ChaCha20Rng::seed_from_u64(0);
        for _ in 0..100 {
            let s = d.sample(&mut rng);
            assert!((0.0..1.0).contains(&s), "got {s}");
        }
    }

    #[test]
    fn is_positive_only() {
        assert!(Distribution::Constant(1.0).is_positive_only());
        assert!(!Distribution::Constant(-1.0).is_positive_only());
        assert!(Distribution::LogNormal { mu: 0.0, sigma: 1.0 }.is_positive_only());
        assert!(!Distribution::Normal { mean: 0.0, std_dev: 1.0 }.is_positive_only());
        assert!(Distribution::Uniform { min: 1.0, max: 2.0 }.is_positive_only());
        assert!(!Distribution::Uniform { min: -1.0, max: 1.0 }.is_positive_only());
    }
}
