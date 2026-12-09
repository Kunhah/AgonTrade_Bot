//! AgonTrade's publication gate, ported from the research code that decides which
//! strategies the app may call "validated". A rule must pass all three:
//!
//! G1  smaller max drawdown than holding the same token on >= 75% of tokens
//! G2  smaller max drawdown than holding in >= 75% of token × fold cells (5 folds)
//! G3  smarter than random timing: shuffle the rule's own in- and out-of-market spells
//!     (same trades, same time invested, same sizes) and ask whether the rule's average
//!     drawdown is lower than random timing produces. Bonferroni-adjusted p < 0.10.
//!
//! Passing means "drawdown tool", never "beats holding".

pub const G1_MIN: f64 = 0.75;
pub const G2_MIN: f64 = 0.75;
pub const G3_MAX: f64 = 0.10;
pub const FOLDS: usize = 5;

/// Deterministic RNG (SplitMix64), so every run of the report is reproducible.
pub struct Rng(u64);
impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }
    pub fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            let j = (self.next_u64() % (i as u64 + 1)) as usize;
            v.swap(i, j);
        }
    }
}

/// One token's inputs to G3: per-bar returns (death shows up as a return of recovery-1),
/// and the rule's state and exposure path.
pub struct PlaceboInput {
    pub r: Vec<f64>,
    pub state: Vec<bool>,
    pub weight: Vec<f64>,
}

/// Run-length encoding of the rule's state: (start, length, state).
fn spells(state: &[bool]) -> Vec<(usize, usize, bool)> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < state.len() {
        let s = state[i];
        let mut j = i + 1;
        while j < state.len() && state[j] == s {
            j += 1;
        }
        out.push((i, j - i, s));
        i = j;
    }
    out
}

/// Max drawdown of a constant-size-per-spell exposure path: w[t] earns r[t+1]; |dw| pays `fee`.
fn path_dd(r: &[f64], w: &[f64], fee: f64) -> f64 {
    let mut eq = 1.0;
    let mut peak = 1.0;
    let mut dd: f64 = 0.0;
    let mut prev_w = 0.0;
    for t in 0..w.len() {
        let turn = (w[t] - prev_w).abs();
        eq *= 1.0 - fee * turn;
        if t + 1 < r.len() {
            eq *= (1.0 + w[t] * r[t + 1]).max(0.0);
        }
        prev_w = w[t];
        peak = f64::max(peak, eq);
        dd = dd.max(1.0 - eq / peak);
    }
    dd
}

/// Returns the rule's own drawdown (same approximation as the random paths) and `runs`
/// drawdowns from shuffled spell orderings.
pub fn random_timing(inp: &PlaceboInput, runs: usize, fee: f64, rng: &mut Rng) -> (f64, Vec<f64>) {
    let sp = spells(&inp.state);
    let spell_w: Vec<f64> = sp.iter().map(|&(st, _, _)| inp.weight[st.min(inp.weight.len() - 1)]).collect();
    let expand = |order: &[usize]| -> Vec<f64> {
        let mut w = Vec::with_capacity(inp.state.len());
        for &k in order {
            w.extend(std::iter::repeat(spell_w[k]).take(sp[k].1));
        }
        w
    };
    let identity: Vec<usize> = (0..sp.len()).collect();
    let rule_dd = path_dd(&inp.r, &expand(&identity), fee);
    let up: Vec<usize> = identity.iter().copied().filter(|&k| sp[k].2).collect();
    let dn: Vec<usize> = identity.iter().copied().filter(|&k| !sp[k].2).collect();
    let mut out = Vec::with_capacity(runs);
    for _ in 0..runs {
        let (mut u, mut d) = (up.clone(), dn.clone());
        rng.shuffle(&mut u);
        rng.shuffle(&mut d);
        let (mut ui, mut di) = (u.into_iter(), d.into_iter());
        // Keep the alternation and starting state: each slot keeps its state, gets a random spell of that state.
        let order: Vec<usize> = sp.iter().map(|&(_, _, s)| if s { ui.next().unwrap() } else { di.next().unwrap() }).collect();
        out.push(path_dd(&inp.r, &expand(&order), fee));
    }
    (rule_dd, out)
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct GateResult {
    pub tokens: usize,
    pub g1: f64,
    pub g2: f64,
    pub p_raw: f64,
    pub p_adj: f64,
    pub tests_counted: usize,
    pub rule_mean_dd: f64,
    pub random_median_dd: f64,
    pub pass_g1: bool,
    pub pass_g2: bool,
    pub pass_g3: bool,
    pub pass: bool,
}

/// `pairs`: per token (rule equity, hold equity) from the same start.
/// `placebo`: per token G3 inputs. `tests_counted`: Bonferroni count (every gate test ever run).
pub fn evaluate(pairs: &[(Vec<f64>, Vec<f64>)], placebo: Vec<PlaceboInput>, runs: usize, fee: f64, tests_counted: usize, seed: u64) -> GateResult {
    let n = pairs.len();
    let g1 = pairs.iter().filter(|(r, h)| super::engine::max_dd(r) < super::engine::max_dd(h)).count() as f64 / n.max(1) as f64;
    let mut cells = 0usize;
    let mut cut = 0usize;
    for (r, h) in pairs {
        let len = r.len();
        for k in 0..FOLDS {
            let (a, b) = (k * len / FOLDS, (k + 1) * len / FOLDS);
            if b - a < 2 {
                continue;
            }
            cells += 1;
            if super::engine::max_dd(&r[a..b]) < super::engine::max_dd(&h[a..b]) {
                cut += 1;
            }
        }
    }
    let g2 = cut as f64 / cells.max(1) as f64;

    // G3, parallel over tokens. Each token gets its own seeded stream.
    let threads = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).min(16);
    let chunk = placebo.len().div_ceil(threads).max(1);
    let results: Vec<(f64, Vec<f64>)> = std::thread::scope(|sc| {
        let handles: Vec<_> = placebo
            .chunks(chunk)
            .enumerate()
            .map(|(ci, part)| {
                sc.spawn(move || {
                    part.iter()
                        .enumerate()
                        .map(|(i, inp)| {
                            let mut rng = Rng::new(seed ^ ((ci * chunk + i) as u64).wrapping_mul(0x9E3779B97F4A7C15));
                            random_timing(inp, runs, fee, &mut rng)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    let m = results.len().max(1) as f64;
    let rule_mean = results.iter().map(|(d, _)| d).sum::<f64>() / m;
    let mut rand_mean = vec![0.0; runs];
    for (_, v) in &results {
        for (k, d) in v.iter().enumerate() {
            rand_mean[k] += d / m;
        }
    }
    let p_raw = (1 + rand_mean.iter().filter(|&&x| x <= rule_mean).count()) as f64 / (runs + 1) as f64;
    let p_adj = (p_raw * tests_counted as f64).min(1.0);
    let mut sorted = rand_mean.clone();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let random_median_dd = sorted.get(sorted.len() / 2).copied().unwrap_or(f64::NAN);
    let (pass_g1, pass_g2, pass_g3) = (g1 >= G1_MIN, g2 >= G2_MIN, p_adj < G3_MAX);
    GateResult {
        tokens: n,
        g1,
        g2,
        p_raw,
        p_adj,
        tests_counted,
        rule_mean_dd: rule_mean,
        random_median_dd,
        pass_g1,
        pass_g2,
        pass_g3,
        pass: n > 0 && pass_g1 && pass_g2 && pass_g3,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn random_timing_rule_does_not_pass_g3() {
        // A rule whose spells are themselves random must not look "smarter than random".
        let mut rng = Rng::new(1);
        let mut inputs = Vec::new();
        for _ in 0..30 {
            let r: Vec<f64> = (0..2000).map(|_| ((rng.next_u64() % 2001) as f64 / 1000.0 - 1.0) * 0.02).collect();
            let mut state = Vec::new();
            let mut s = false;
            while state.len() < 2000 {
                let len = 20 + (rng.next_u64() % 200) as usize;
                state.extend(std::iter::repeat(s).take(len));
                s = !s;
            }
            state.truncate(2000);
            let weight = state.iter().map(|&b| if b { 1.0 } else { 0.0 }).collect();
            inputs.push(PlaceboInput { r, state, weight });
        }
        let pairs: Vec<(Vec<f64>, Vec<f64>)> = vec![(vec![1.0, 0.9], vec![1.0, 0.8]); 30];
        let g = evaluate(&pairs, inputs, 400, 0.0025, 1, 9);
        assert!(g.p_raw > 0.05, "random timing passed G3 with p={}", g.p_raw);
    }
}

