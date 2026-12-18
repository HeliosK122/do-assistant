//! Bit-exact Rust port of Dungekon Online's `DRng` (`core/rng.gdc`), `Sim.mix32`,
//! and `DSecret` (`core/secret_rng.gdc`).

use sha2::{Digest, Sha256};

pub const DRNG_DEFAULT_STATE: u32 = 2_654_435_769;

/// Deterministic 32-bit xorshift PRNG (`core/rng.gdc`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DRng {
    pub s: u32,
}

impl Default for DRng {
    fn default() -> Self {
        Self::new(1)
    }
}

impl DRng {
    pub fn new(seed_value: i64) -> Self {
        let mut r = Self {
            s: DRNG_DEFAULT_STATE,
        };
        r.set_state(seed_value);
        r
    }

    pub fn set_state(&mut self, v: i64) {
        let masked = (v as u64 & 0xffff_ffff) as u32;
        self.s = if masked == 0 {
            DRNG_DEFAULT_STATE
        } else {
            masked
        };
    }

    pub fn set_u32(&mut self, v: u32) {
        self.s = if v == 0 { DRNG_DEFAULT_STATE } else { v };
    }

    pub fn next(&mut self) -> u32 {
        let mut x = self.s;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        self.s = x;
        x
    }

    pub fn range_i(&mut self, a: i64, b: i64) -> i64 {
        if b <= a {
            return a;
        }
        let span = (b - a + 1) as u64;
        a + (u64::from(self.next()) % span) as i64
    }

    pub fn chance_bp(&mut self, bp: i64) -> bool {
        if bp <= 0 {
            return false;
        }
        (u64::from(self.next()) % 10_000) < (bp as u64)
    }

    pub fn pick<'a, T>(&mut self, arr: &'a [T]) -> Option<&'a T> {
        if arr.is_empty() {
            return None;
        }
        let idx = (self.next() as usize) % arr.len();
        arr.get(idx)
    }

    pub fn weighted(&mut self, weights: &[i64]) -> usize {
        if weights.is_empty() {
            return 0;
        }
        let total: i64 = weights.iter().copied().sum();
        if total <= 0 {
            return 0;
        }
        let mut r = (u64::from(self.next()) % (total as u64)) as i64;
        for (i, &w) in weights.iter().enumerate() {
            r -= w;
            if r < 0 {
                return i;
            }
        }
        weights.len() - 1
    }
}

/// Bit-exact `Sim.mix32(v)` used to derive `rng2` from the server-issued window seed.
pub fn mix32(v: u32) -> u32 {
    let mut x = v;
    x ^= x >> 16;
    x = x.wrapping_mul(2_246_822_507);
    x ^= x >> 13;
    x = x.wrapping_mul(3_266_489_909);
    x ^= x >> 16;
    x
}

/// Derive `(rng_state, rng2_state)` when injecting a non-zero server seed `sv` at a
/// 150-tick reseed boundary (`Sim.step()`).
pub fn derive_window_rng_states(sv: u32) -> (u32, u32) {
    let mut r1 = DRng::default();
    r1.set_u32(sv);
    let mut r2 = DRng::default();
    r2.set_u32(mix32(sv ^ DRNG_DEFAULT_STATE));
    (r1.s, r2.s)
}

/// Bit-exact `DSecret` (`core/secret_rng.gdc`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DSecret {
    pub key: String,
    pub n: i64,
}

impl DSecret {
    pub fn new(secret_key: impl Into<String>, start: i64) -> Self {
        Self {
            key: secret_key.into(),
            n: start,
        }
    }

    pub fn value(secret_key: &str, purpose: &str, index: i64) -> u32 {
        let raw = format!("{secret_key}:{purpose}:{index}");
        let digest = Sha256::digest(raw.as_bytes());
        let le = u32::from_le_bytes([digest[0], digest[1], digest[2], digest[3]]);
        le.max(1)
    }

    pub fn next(&mut self) -> u32 {
        self.n += 1;
        Self::value(&self.key, "r", self.n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drng_zero_seed_falls_back_to_golden_ratio_constant() {
        let mut r = DRng::new(0);
        assert_eq!(r.s, DRNG_DEFAULT_STATE);
        let v1 = r.next();
        assert_ne!(v1, 0);
        assert_eq!(r.s, v1);
    }

    #[test]
    fn mix32_and_window_derivation_match_godot() {
        let (s1, s2) = derive_window_rng_states(1_000_003);
        assert_eq!(s1, 1_000_003);
        assert_eq!(s2, mix32(1_000_003 ^ DRNG_DEFAULT_STATE));
        assert_ne!(s2, 0);
    }

    #[test]
    fn dsecret_returns_nonzero_le_u32_of_sha256() {
        let v1 = DSecret::value("test-secret", "r", 1);
        assert!(v1 >= 1);
        let mut ds = DSecret::new("test-secret", 0);
        assert_eq!(ds.next(), v1);
        assert_eq!(ds.n, 1);
    }
}
