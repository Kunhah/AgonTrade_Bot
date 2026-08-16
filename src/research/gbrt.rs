//! From-scratch histogram gradient-boosted regression trees (LightGBM-style),
//! with ZERO external dependencies.
//!
//! Purpose: the honest "can a nonlinear tree model find signal that the linear IC
//! screen and the neural net miss?" probe — the XGBoost step from the research
//! critique ("if the signal is real, XGBoost often finds it"). Trees capture
//! feature *interactions* and *thresholds* a linear model can't, and give a
//! natural feature-importance readout (total split gain).
//!
//! Design, kept deliberately small and auditable:
//!   * squared-error boosting (fit each tree to the residual),
//!   * features quantile-binned once per training set (histograms → fast splits,
//!     no per-node sorting), split thresholds stored as real feature values so
//!     `predict` needs only raw comparisons,
//!   * depth-limited trees, L2 leaf regularisation, XGBoost-style split gain,
//!   * NaN imputed with the *train* median per feature (funding/warm-up columns
//!     are undefined early), computed on the train slice only — no leakage.
//!
//! It is evaluated the SAME way as everything else in this crate: walk-forward,
//! out-of-sample, never in-sample. A tree model that memorises the train slice
//! but scores ~0 IC out-of-sample is the expected null for price data, and this
//! module is built to make that null easy to see, not to hide it.

/// Hyper-parameters. Deliberately conservative — a shallow, well-regularised
/// ensemble is the honest tool for a tiny-signal search; deep trees just memorise.
#[derive(Debug, Clone)]
pub struct GbrtParams {
    pub n_trees: usize,
    pub max_depth: usize,
    pub learning_rate: f64,
    pub min_leaf: usize,
    pub n_bins: usize,
    /// L2 regularisation on leaf weights (XGBoost `lambda`).
    pub lambda: f64,
    /// Minimum split gain to accept a split (XGBoost `gamma`).
    pub min_gain: f64,
}

impl Default for GbrtParams {
    fn default() -> Self {
        GbrtParams {
            n_trees: 80,
            max_depth: 3,
            learning_rate: 0.05,
            min_leaf: 30,
            n_bins: 32,
            lambda: 1.0,
            min_gain: 1e-6,
        }
    }
}

/// Per-feature quantile bin edges + median (for NaN imputation), fit on train only.
struct Binner {
    /// `edges[f]` = ascending split thresholds for feature `f` (len ≤ n_bins-1).
    edges: Vec<Vec<f64>>,
    /// `median[f]` = train median of feature `f`, used to impute non-finite values.
    median: Vec<f64>,
}

impl Binner {
    fn fit(x: &[Vec<f64>], n_features: usize, n_bins: usize) -> Binner {
        let mut edges = Vec::with_capacity(n_features);
        let mut median = Vec::with_capacity(n_features);
        for f in 0..n_features {
            let mut col: Vec<f64> = x.iter().map(|r| r[f]).filter(|v| v.is_finite()).collect();
            col.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            median.push(if col.is_empty() { 0.0 } else { col[col.len() / 2] });
            // Quantile edges: n_bins-1 interior cut points at even rank spacing,
            // deduplicated (constant/low-cardinality features get fewer bins).
            let mut e = Vec::new();
            if col.len() >= 2 {
                for b in 1..n_bins {
                    let q = (b as f64 / n_bins as f64) * (col.len() - 1) as f64;
                    let v = col[q.round() as usize];
                    if e.last().map(|&l: &f64| l < v).unwrap_or(true) {
                        e.push(v);
                    }
                }
            }
            edges.push(e);
        }
        Binner { edges, median }
    }

    /// Bin index of a value for feature `f` (0..=edges.len()); non-finite → median.
    #[inline]
    fn bin(&self, f: usize, v: f64) -> usize {
        let x = if v.is_finite() { v } else { self.median[f] };
        // First edge strictly greater than x → that bin.
        match self.edges[f].binary_search_by(|e| e.partial_cmp(&x).unwrap_or(std::cmp::Ordering::Equal)) {
            Ok(i) => i + 1, // x equals an edge → goes right of it
            Err(i) => i,
        }
    }

    #[inline]
    fn n_bins_for(&self, f: usize) -> usize {
        self.edges[f].len() + 1
    }
}

/// A split node stores the feature and the REAL-valued threshold (≤ goes left).
#[derive(Debug, Clone)]
enum Node {
    Leaf(f64),
    Split { feature: usize, threshold: f64, left: Box<Node>, right: Box<Node> },
}

impl Node {
    fn predict(&self, x: &[f64], median: &[f64]) -> f64 {
        match self {
            Node::Leaf(v) => *v,
            Node::Split { feature, threshold, left, right } => {
                let xv = {
                    let v = x[*feature];
                    if v.is_finite() { v } else { median[*feature] }
                };
                if xv <= *threshold {
                    left.predict(x, median)
                } else {
                    right.predict(x, median)
                }
            }
        }
    }
}

/// A trained gradient-boosted regression ensemble.
pub struct Gbrt {
    base: f64,
    lr: f64,
    trees: Vec<Node>,
    binner: Binner,
    importance: Vec<f64>,
    n_features: usize,
}

impl Gbrt {
    /// Train on `x` (row-major features) against target `y`. Rows with non-finite
    /// `y` are dropped. Returns `None` if fewer than `2*min_leaf` usable rows.
    pub fn train(x: &[Vec<f64>], y: &[f64], p: &GbrtParams) -> Option<Gbrt> {
        let n_features = x.first().map(|r| r.len())?;
        // Keep only rows with a finite label.
        let rows: Vec<usize> = (0..x.len().min(y.len())).filter(|&i| y[i].is_finite()).collect();
        if rows.len() < 2 * p.min_leaf.max(1) {
            return None;
        }
        let xr: Vec<&Vec<f64>> = rows.iter().map(|&i| &x[i]).collect();
        let yr: Vec<f64> = rows.iter().map(|&i| y[i]).collect();

        let binner = Binner::fit(
            &xr.iter().map(|r| (*r).clone()).collect::<Vec<_>>(),
            n_features,
            p.n_bins,
        );
        // Pre-bin every (row, feature) once.
        let n = xr.len();
        let binned: Vec<Vec<usize>> = (0..n)
            .map(|i| (0..n_features).map(|f| binner.bin(f, xr[i][f])).collect())
            .collect();

        let base = yr.iter().sum::<f64>() / n as f64;
        let mut pred = vec![base; n];
        let mut trees = Vec::with_capacity(p.n_trees);
        let mut importance = vec![0.0_f64; n_features];

        for _ in 0..p.n_trees {
            // Residual = negative gradient of squared error.
            let resid: Vec<f64> = (0..n).map(|i| yr[i] - pred[i]).collect();
            let all: Vec<usize> = (0..n).collect();
            let tree = build_tree(&binned, &binner, &resid, &all, n_features, 0, p, &mut importance);
            for i in 0..n {
                pred[i] += p.learning_rate * tree.predict(xr[i], &binner.median);
            }
            trees.push(tree);
        }

        Some(Gbrt { base, lr: p.learning_rate, trees, binner, importance, n_features })
    }

    /// Predict the target for one raw feature row.
    pub fn predict(&self, x: &[f64]) -> f64 {
        let mut s = self.base;
        for t in &self.trees {
            s += self.lr * t.predict(x, &self.binner.median);
        }
        s
    }

    /// Total split gain attributed to each feature, normalised to sum to 1.
    /// The tree model's answer to "which inputs actually mattered?".
    pub fn feature_importance(&self) -> Vec<f64> {
        let total: f64 = self.importance.iter().sum();
        if total > 0.0 {
            self.importance.iter().map(|g| g / total).collect()
        } else {
            vec![0.0; self.n_features]
        }
    }
}

/// Recursively build one regression tree over binned features using gradient
/// histograms. `rows` are the sample indices at this node.
fn build_tree(
    binned: &[Vec<usize>],
    binner: &Binner,
    resid: &[f64],
    rows: &[usize],
    n_features: usize,
    depth: usize,
    p: &GbrtParams,
    importance: &mut [f64],
) -> Node {
    let sum: f64 = rows.iter().map(|&i| resid[i]).sum();
    let cnt = rows.len() as f64;
    let leaf_value = sum / (cnt + p.lambda);

    if depth >= p.max_depth || rows.len() < 2 * p.min_leaf {
        return Node::Leaf(leaf_value);
    }

    // Parent objective term for gain: S^2/(n+lambda).
    let parent = sum * sum / (cnt + p.lambda);
    let mut best: Option<(usize, usize, f64)> = None; // (feature, bin_threshold, gain)

    for f in 0..n_features {
        let nb = binner.n_bins_for(f);
        if nb < 2 {
            continue;
        }
        // Histogram of (sum residual, count) per bin for this feature.
        let mut hsum = vec![0.0_f64; nb];
        let mut hcnt = vec![0.0_f64; nb];
        for &i in rows {
            let b = binned[i][f];
            hsum[b] += resid[i];
            hcnt[b] += 1.0;
        }
        // Scan cut points: everything in bins [0..=b] goes left.
        let (mut sl, mut nl) = (0.0_f64, 0.0_f64);
        for b in 0..nb - 1 {
            sl += hsum[b];
            nl += hcnt[b];
            let (sr, nr) = (sum - sl, cnt - nl);
            if nl < p.min_leaf as f64 || nr < p.min_leaf as f64 {
                continue;
            }
            let gain = sl * sl / (nl + p.lambda) + sr * sr / (nr + p.lambda) - parent;
            if gain > p.min_gain && best.map(|(_, _, g)| gain > g).unwrap_or(true) {
                best = Some((f, b, gain));
            }
        }
    }

    let Some((feat, bin_thr, gain)) = best else {
        return Node::Leaf(leaf_value);
    };
    importance[feat] += gain;
    // Real-valued threshold = the bin's upper edge (edges[feat][bin_thr]).
    let threshold = binner.edges[feat][bin_thr];

    let mut left = Vec::new();
    let mut right = Vec::new();
    for &i in rows {
        if binned[i][feat] <= bin_thr {
            left.push(i);
        } else {
            right.push(i);
        }
    }
    if left.is_empty() || right.is_empty() {
        return Node::Leaf(leaf_value);
    }

    Node::Split {
        feature: feat,
        threshold,
        left: Box::new(build_tree(binned, binner, resid, &left, n_features, depth + 1, p, importance)),
        right: Box::new(build_tree(binned, binner, resid, &right, n_features, depth + 1, p, importance)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> GbrtParams {
        GbrtParams { n_trees: 200, max_depth: 3, learning_rate: 0.1, min_leaf: 10, n_bins: 32, lambda: 1.0, min_gain: 1e-9 }
    }

    /// Deterministic uniform-[0,1) PRNG (SplitMix64) so features/targets are
    /// genuinely INDEPENDENT — the earlier tests used modular arithmetic that
    /// secretly coupled the "noise" columns to the signal, and to the row index.
    fn u01(state: &mut u64) -> f64 {
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        ((z >> 11) as f64) / ((1u64 << 53) as f64)
    }

    #[test]
    fn learns_a_real_threshold_and_predicts_out_of_sample() {
        // y = step(a>0.6) with an INDEPENDENT noise feature b and additive label
        // noise. A greedy tree learns single-feature thresholds well; the test is
        // that it predicts a HELD-OUT tail (not just memorises train).
        let mut s = 42u64;
        let mut x = Vec::new();
        let mut y = Vec::new();
        for _ in 0..2000 {
            let a = u01(&mut s);
            let b = u01(&mut s); // independent noise feature
            let noise = u01(&mut s) - 0.5;
            x.push(vec![a, b]);
            y.push(if a > 0.6 { 1.0 } else { 0.0 } + 0.1 * noise);
        }
        let (xtr, xte) = (x[..1500].to_vec(), &x[1500..]);
        let (ytr, yte) = (&y[..1500], &y[1500..]);
        let m = Gbrt::train(&xtr, ytr, &params()).expect("trains");
        let preds: Vec<f64> = xte.iter().map(|r| m.predict(r)).collect();
        let ic = crate::research::ic::spearman(&preds, yte);
        assert!(ic > 0.5, "should predict a real signal out-of-sample, got IC={ic}");
    }

    #[test]
    fn feature_importance_flags_the_used_feature() {
        // y depends only on a; b is INDEPENDENT noise. Importance must favour a.
        let mut s = 7u64;
        let mut x = Vec::new();
        let mut y = Vec::new();
        for _ in 0..1500 {
            let a = u01(&mut s);
            let b = u01(&mut s); // truly independent draw
            x.push(vec![a, b]);
            y.push(if a > 0.5 { 2.0 } else { -2.0 });
        }
        let m = Gbrt::train(&x, &y, &params()).unwrap();
        let imp = m.feature_importance();
        assert!(imp[0] > imp[1], "signal feature should dominate: {imp:?}");
        assert!(imp[0] > 0.8, "signal feature should carry most gain: {imp:?}");
    }

    #[test]
    fn handles_nan_via_train_median_imputation() {
        let mut s = 99u64;
        let mut x = Vec::new();
        let mut y = Vec::new();
        for _ in 0..800 {
            let a = u01(&mut s);
            let v = if u01(&mut s) < 0.2 { f64::NAN } else { a };
            x.push(vec![v]);
            y.push(a);
        }
        let m = Gbrt::train(&x, &y, &params()).unwrap();
        assert!(m.predict(&[f64::NAN]).is_finite());
        assert!(m.predict(&[0.5]).is_finite());
    }

    #[test]
    fn pure_noise_target_gives_near_zero_out_of_sample() {
        // Features and target all INDEPENDENT random: the ensemble may fit train
        // but must not predict a held-out tail. This is the null the whole --xgb
        // probe relies on — if it were violated the harness would cry wolf.
        let mut s = 123u64;
        let mut x = Vec::new();
        let mut y = Vec::new();
        for _ in 0..2000 {
            x.push(vec![u01(&mut s), u01(&mut s), u01(&mut s)]);
            y.push(u01(&mut s)); // unrelated to the features
        }
        let (xtr, xte) = (x[..1400].to_vec(), &x[1400..]);
        let (ytr, yte) = (&y[..1400], &y[1400..]);
        let m = Gbrt::train(&xtr, ytr, &params()).unwrap();
        let preds: Vec<f64> = xte.iter().map(|r| m.predict(r)).collect();
        let ic = crate::research::ic::spearman(&preds, yte);
        assert!(ic.abs() < 0.2, "held-out noise correlation should be ~0, got {ic}");
    }
}
