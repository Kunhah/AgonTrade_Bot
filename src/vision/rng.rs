//! A tiny, dependency-free, deterministic PRNG for the vision module.
//!
//! Training data and the model that comes out of it must be reproducible: the
//! same trainer invocation has to produce byte-identical weights, or "which
//! model is deployed" stops being an answerable question. A seeded PCG-XSH-RR
//! generator owned by this module gives that guarantee without depending on
//! whatever `rand` is doing across versions.

/// PCG32 (XSH-RR). Small, fast, and statistically far better than an LCG's low
/// bits — which matters because most draws here are `next_range` on small
/// spans, exactly where a naive LCG is worst.
#[derive(Debug, Clone)]
pub struct Rng {
    state: u64,
    increment: u64,
}

const MULTIPLIER: u64 = 6_364_136_223_846_793_005;

impl Rng {
    pub fn new(seed: u64) -> Self {
        let mut rng = Rng {
            state: 0,
            // Must be odd. Mixing the seed in keeps different seeds on
            // different streams rather than merely different offsets.
            increment: (seed << 1) | 1,
        };
        rng.next_u32();
        rng.state = rng.state.wrapping_add(seed);
        rng.next_u32();
        rng
    }

    pub fn next_u32(&mut self) -> u32 {
        let old = self.state;
        self.state = old.wrapping_mul(MULTIPLIER).wrapping_add(self.increment);
        let xorshifted = (((old >> 18) ^ old) >> 27) as u32;
        let rotation = (old >> 59) as u32;
        xorshifted.rotate_right(rotation)
    }

    /// Uniform in [0, 1).
    pub fn next_f32(&mut self) -> f32 {
        // 24 bits is exactly the f32 mantissa, so every output is representable
        // and the distribution has no gaps.
        (self.next_u32() >> 8) as f32 / (1u32 << 24) as f32
    }

    /// Uniform in [low, high).
    pub fn range_f32(&mut self, low: f32, high: f32) -> f32 {
        low + (high - low) * self.next_f32()
    }

    /// Uniform integer in [low, high]. Returns `low` when the span is empty.
    pub fn range_usize(&mut self, low: usize, high: usize) -> usize {
        if high <= low {
            return low;
        }
        low + (self.next_u32() as usize) % (high - low + 1)
    }

    pub fn chance(&mut self, probability: f32) -> bool {
        self.next_f32() < probability
    }

    /// Standard normal via Box–Muller. Used for price-path noise, where a
    /// uniform draw would produce visibly unnatural charts.
    pub fn normal(&mut self) -> f32 {
        let u1 = self.next_f32().max(f32::MIN_POSITIVE);
        let u2 = self.next_f32();
        (-2.0 * u1.ln()).sqrt() * (std::f32::consts::TAU * u2).cos()
    }

    /// Fisher–Yates, so training sample order is shuffled deterministically.
    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for index in (1..items.len()).rev() {
            items.swap(index, self.range_usize(0, index));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_seed_gives_same_stream() {
        let mut left = Rng::new(42);
        let mut right = Rng::new(42);
        for _ in 0..64 {
            assert_eq!(left.next_u32(), right.next_u32());
        }
    }

    #[test]
    fn different_seeds_diverge() {
        let mut left = Rng::new(1);
        let mut right = Rng::new(2);
        assert!((0..16).any(|_| left.next_u32() != right.next_u32()));
    }

    #[test]
    fn floats_stay_in_unit_interval() {
        let mut rng = Rng::new(7);
        for _ in 0..10_000 {
            let value = rng.next_f32();
            assert!((0.0..1.0).contains(&value), "{value} out of range");
        }
    }

    #[test]
    fn range_usize_is_inclusive_and_bounded() {
        let mut rng = Rng::new(9);
        let mut seen_low = false;
        let mut seen_high = false;
        for _ in 0..5_000 {
            let value = rng.range_usize(3, 6);
            assert!((3..=6).contains(&value));
            seen_low |= value == 3;
            seen_high |= value == 6;
        }
        assert!(seen_low && seen_high, "range endpoints must be reachable");
    }

    #[test]
    fn empty_range_returns_low() {
        let mut rng = Rng::new(11);
        assert_eq!(rng.range_usize(5, 5), 5);
        assert_eq!(rng.range_usize(5, 2), 5);
    }

    #[test]
    fn shuffle_is_a_permutation() {
        let mut rng = Rng::new(13);
        let mut items: Vec<usize> = (0..50).collect();
        rng.shuffle(&mut items);
        items.sort_unstable();
        assert_eq!(items, (0..50).collect::<Vec<_>>());
    }
}
