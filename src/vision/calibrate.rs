//! Pixel row → price. The step that decides whether a reading is quantitative
//! or merely a picture of a shape.
//!
//! A charting app's price axis is an affine (or log-affine) map from screen row
//! to price, so two correct ticks are enough to invert it. The problem is that
//! OCR sometimes returns a tick that is *almost* right — a misread `8` for a
//! `3` shifts one label by thousands — and a least-squares fit over all ticks
//! quietly spreads that error across every bar.
//!
//! So the fit is consensus-based: try every pair of ticks as a hypothesis, keep
//! the hypothesis the most other ticks agree with, then refit on that consensus
//! set. A single bad label loses the vote instead of poisoning the answer. On
//! top of that, the accepted fit must be monotone (price falls as the row index
//! grows — the axis runs the other way on screen) and low-residual, or we
//! report **no calibration** and the reading is published as shape-only.
//!
//! Refusing to calibrate is a normal outcome here, not a failure path.

use serde::Serialize;

use super::ocr::AxisLabel;

/// Whether the axis is linear or logarithmic. Log axes are common on
/// multi-year crypto charts and a linear fit to one is wrong everywhere except
/// at the two ticks it was fit through.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScaleKind {
    Linear,
    Logarithmic,
}

/// Where the mapping came from. Surfaced to the user, because a price derived
/// from their own typed bounds carries different weight than one we read off
/// the axis.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CalibrationSource {
    /// Fitted from axis labels recognised by the glyph head.
    AxisOcr,
    /// Derived from price bounds the caller supplied for the plot area.
    UserSupplied,
}

/// An accepted pixel→price mapping.
#[derive(Debug, Clone, Serialize)]
pub struct Calibration {
    pub kind: ScaleKind,
    pub source: CalibrationSource,
    /// `value = intercept + slope * y`, where `value` is the price on a linear
    /// axis and `ln(price)` on a logarithmic one.
    pub slope: f64,
    pub intercept: f64,
    /// Ticks in the consensus set (2 for a user-supplied mapping).
    pub ticks_used: usize,
    /// Ticks that were read but disagreed with the accepted fit.
    pub ticks_rejected: usize,
    /// Coefficient of determination over the consensus set.
    pub r_squared: f64,
    /// Largest residual as a percentage of the calibrated price at that row.
    /// This is the honest error bar on every price in the reading.
    pub max_residual_pct: f64,
}

impl Calibration {
    /// Price at a (possibly fractional) image row.
    pub fn price_at(&self, y: f32) -> f64 {
        let raw = self.intercept + self.slope * f64::from(y);
        match self.kind {
            ScaleKind::Linear => raw,
            ScaleKind::Logarithmic => raw.exp(),
        }
    }

    /// True when the mapping produces usable, positive prices across the panel.
    pub fn is_usable(&self, top: f32, bottom: f32) -> bool {
        let high = self.price_at(top);
        let low = self.price_at(bottom);
        high.is_finite() && low.is_finite() && low > 0.0 && high > low
    }
}

/// Maximum residual, as a fraction of the fitted price, for a tick to count as
/// agreeing with a hypothesis. Charting apps place labels on exact rows, so a
/// correct tick lands well inside this; a misread digit lands far outside.
const INLIER_TOLERANCE: f64 = 0.02;
/// Minimum R² for an accepted fit. An axis is a straight line by construction,
/// so anything less means we are fitting noise.
const MIN_R_SQUARED: f64 = 0.9985;
/// Largest residual we will publish. Above this the prices are not worth the
/// decimal places we would print them with.
const MAX_ACCEPTED_RESIDUAL_PCT: f64 = 1.5;

/// Build a mapping from caller-supplied bounds on the plot area.
///
/// `top_price` is the price at row `top_y`, `bottom_price` at `bottom_y`. The
/// caller is asserting these, so there is nothing to validate beyond
/// well-formedness — but the bounds must still describe a real axis.
pub fn from_bounds(
    top_y: f32,
    top_price: f64,
    bottom_y: f32,
    bottom_price: f64,
    kind: ScaleKind,
) -> Result<Calibration, String> {
    if !top_price.is_finite() || !bottom_price.is_finite() {
        return Err("Price bounds must be finite numbers.".to_string());
    }
    if top_price <= bottom_price {
        return Err("The top price must be greater than the bottom price.".to_string());
    }
    if kind == ScaleKind::Logarithmic && bottom_price <= 0.0 {
        return Err("A logarithmic axis needs a positive bottom price.".to_string());
    }
    if kind == ScaleKind::Linear && bottom_price < 0.0 {
        return Err("The bottom price cannot be negative.".to_string());
    }
    let span = f64::from(bottom_y - top_y);
    if span.abs() < 1.0 {
        return Err("The two price bounds must be on different rows.".to_string());
    }
    let (top_value, bottom_value) = match kind {
        ScaleKind::Linear => (top_price, bottom_price),
        ScaleKind::Logarithmic => (top_price.ln(), bottom_price.ln()),
    };
    let slope = (bottom_value - top_value) / span;
    Ok(Calibration {
        kind,
        source: CalibrationSource::UserSupplied,
        slope,
        intercept: top_value - slope * f64::from(top_y),
        ticks_used: 2,
        ticks_rejected: 0,
        r_squared: 1.0,
        max_residual_pct: 0.0,
    })
}

/// Fit a mapping from recognised axis labels. Returns `None` when no fit clears
/// the acceptance bar.
pub fn from_axis_labels(labels: &[AxisLabel]) -> Option<Calibration> {
    // Only labels that parsed to a positive number are candidate ticks; a
    // time-axis entry or an unparsed string is not evidence about price.
    let ticks: Vec<(f64, f64)> = labels
        .iter()
        .filter_map(|label| {
            label
                .value
                .filter(|value| value.is_finite() && *value > 0.0)
                .map(|value| (f64::from(label.y), value))
        })
        .collect();
    if ticks.len() < 3 {
        // Two ticks always fit a line perfectly, so a two-tick "fit" carries no
        // evidence that either was read correctly. Refuse rather than pretend.
        return None;
    }

    // Try both axis shapes and keep whichever earns more agreement; a log axis
    // fit linearly (or the reverse) shows up as rejected ticks.
    [ScaleKind::Linear, ScaleKind::Logarithmic]
        .into_iter()
        .filter_map(|kind| consensus_fit(&ticks, kind))
        .max_by(|left, right| {
            left.ticks_used
                .cmp(&right.ticks_used)
                .then_with(|| right.max_residual_pct.total_cmp(&left.max_residual_pct))
        })
}

fn consensus_fit(ticks: &[(f64, f64)], kind: ScaleKind) -> Option<Calibration> {
    let points: Vec<(f64, f64)> = ticks
        .iter()
        .filter_map(|(y, value)| match kind {
            ScaleKind::Linear => Some((*y, *value)),
            ScaleKind::Logarithmic => (*value > 0.0).then(|| (*y, value.ln())),
        })
        .collect();
    if points.len() < 3 {
        return None;
    }

    // Every pair is a hypothesis. With at most a couple of dozen ticks this is
    // a few hundred evaluations — cheaper than being wrong.
    let mut best: Option<(Vec<(f64, f64)>, f64)> = None;
    for (index, left) in points.iter().enumerate() {
        for right in &points[index + 1..] {
            if (right.0 - left.0).abs() < 1.0 {
                continue;
            }
            let slope = (right.1 - left.1) / (right.0 - left.0);
            // Price must fall as the row index rises. A positive slope means we
            // matched an upside-down axis, which is a misread, not a chart.
            if !slope.is_finite() || slope >= 0.0 {
                continue;
            }
            let intercept = left.1 - slope * left.0;
            let inliers: Vec<(f64, f64)> = points
                .iter()
                .copied()
                .filter(|(y, value)| within_tolerance(*value, intercept + slope * y, kind))
                .collect();
            let score = inliers.len() as f64;
            if best.as_ref().is_none_or(|(current, best_score)| {
                score > *best_score || (score == *best_score && inliers.len() > current.len())
            }) {
                best = Some((inliers, score));
            }
        }
    }

    let (inliers, _) = best?;
    // A consensus of two is the degenerate case again: it is the hypothesis
    // pair agreeing with itself.
    if inliers.len() < 3 {
        return None;
    }

    let (slope, intercept, r_squared) = least_squares(&inliers)?;
    if slope >= 0.0 || r_squared < MIN_R_SQUARED {
        return None;
    }

    let max_residual_pct = inliers
        .iter()
        .map(|(y, value)| {
            let fitted = intercept + slope * y;
            match kind {
                ScaleKind::Linear => {
                    if value.abs() > f64::MIN_POSITIVE {
                        ((fitted - value) / value).abs() * 100.0
                    } else {
                        0.0
                    }
                }
                // In log space the residual *is* a relative error.
                ScaleKind::Logarithmic => ((fitted - value).exp() - 1.0).abs() * 100.0,
            }
        })
        .fold(0.0f64, f64::max);
    if !max_residual_pct.is_finite() || max_residual_pct > MAX_ACCEPTED_RESIDUAL_PCT {
        return None;
    }

    Some(Calibration {
        kind,
        source: CalibrationSource::AxisOcr,
        slope,
        intercept,
        ticks_used: inliers.len(),
        ticks_rejected: points.len() - inliers.len(),
        r_squared,
        max_residual_pct,
    })
}

fn within_tolerance(observed: f64, fitted: f64, kind: ScaleKind) -> bool {
    match kind {
        ScaleKind::Linear => {
            let scale = observed.abs().max(f64::MIN_POSITIVE);
            (observed - fitted).abs() / scale <= INLIER_TOLERANCE
        }
        // Already log-space: an absolute difference is a relative one.
        ScaleKind::Logarithmic => (observed - fitted).abs() <= INLIER_TOLERANCE,
    }
}

/// Ordinary least squares plus R². Returns `None` for a degenerate x-spread.
fn least_squares(points: &[(f64, f64)]) -> Option<(f64, f64, f64)> {
    let count = points.len() as f64;
    if count < 2.0 {
        return None;
    }
    let mean_x = points.iter().map(|(x, _)| x).sum::<f64>() / count;
    let mean_y = points.iter().map(|(_, y)| y).sum::<f64>() / count;
    let mut covariance = 0.0;
    let mut variance_x = 0.0;
    for (x, y) in points {
        covariance += (x - mean_x) * (y - mean_y);
        variance_x += (x - mean_x).powi(2);
    }
    if variance_x <= f64::MIN_POSITIVE {
        return None;
    }
    let slope = covariance / variance_x;
    let intercept = mean_y - slope * mean_x;
    let total: f64 = points.iter().map(|(_, y)| (y - mean_y).powi(2)).sum();
    let residual: f64 = points
        .iter()
        .map(|(x, y)| (y - (intercept + slope * x)).powi(2))
        .sum();
    // A perfectly flat y is not a usable price axis; report R² = 0 so the
    // caller's threshold rejects it rather than dividing by zero.
    let r_squared = if total <= f64::MIN_POSITIVE { 0.0 } else { 1.0 - residual / total };
    Some((slope, intercept, r_squared))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn label(y: f32, value: f64) -> AxisLabel {
        AxisLabel {
            text: format!("{value}"),
            value: Some(value),
            y,
            confidence: 0.95,
        }
    }

    #[test]
    fn linear_axis_is_recovered_exactly() {
        // 100 at row 40, falling 0.5 per row.
        let labels: Vec<AxisLabel> = (0..5)
            .map(|index| {
                let y = 40.0 + index as f32 * 50.0;
                label(y, 100.0 - 0.5 * f64::from(y - 40.0))
            })
            .collect();
        let calibration = from_axis_labels(&labels).expect("fit");
        assert_eq!(calibration.kind, ScaleKind::Linear);
        assert_eq!(calibration.source, CalibrationSource::AxisOcr);
        assert!((calibration.price_at(40.0) - 100.0).abs() < 1e-6);
        assert!((calibration.price_at(140.0) - 50.0).abs() < 1e-6);
        assert_eq!(calibration.ticks_rejected, 0);
    }

    #[test]
    fn logarithmic_axis_is_preferred_when_it_fits_better() {
        // Price halves every 100 rows — badly non-linear.
        let labels: Vec<AxisLabel> = (0..6)
            .map(|index| {
                let y = index as f32 * 100.0;
                label(y, 64_000.0 * 0.5f64.powi(index))
            })
            .collect();
        let calibration = from_axis_labels(&labels).expect("fit");
        assert_eq!(calibration.kind, ScaleKind::Logarithmic);
        assert!((calibration.price_at(0.0) - 64_000.0).abs() / 64_000.0 < 1e-6);
        assert!((calibration.price_at(300.0) - 8_000.0).abs() / 8_000.0 < 1e-6);
    }

    #[test]
    fn a_single_misread_tick_is_outvoted() {
        let mut labels: Vec<AxisLabel> = (0..6)
            .map(|index| {
                let y = 20.0 + index as f32 * 60.0;
                label(y, 500.0 - 2.0 * f64::from(y - 20.0))
            })
            .collect();
        // A digit misread: 380 read as 880.
        labels[1].value = Some(880.0);
        let calibration = from_axis_labels(&labels).expect("fit");
        assert_eq!(calibration.ticks_rejected, 1);
        assert!((calibration.price_at(20.0) - 500.0).abs() < 1e-6);
    }

    #[test]
    fn fewer_than_three_ticks_is_refused() {
        assert!(from_axis_labels(&[label(10.0, 100.0), label(110.0, 50.0)]).is_none());
        assert!(from_axis_labels(&[label(10.0, 100.0)]).is_none());
        assert!(from_axis_labels(&[]).is_none());
    }

    #[test]
    fn an_upside_down_axis_is_refused() {
        // Prices rising with row index is not a price axis.
        let labels: Vec<AxisLabel> = (0..5).map(|i| label(i as f32 * 40.0, 100.0 + i as f64 * 10.0)).collect();
        assert!(from_axis_labels(&labels).is_none());
    }

    #[test]
    fn noise_that_is_not_an_axis_is_refused() {
        let labels = vec![
            label(10.0, 900.0),
            label(50.0, 120.0),
            label(90.0, 640.0),
            label(130.0, 15.0),
            label(170.0, 480.0),
        ];
        assert!(from_axis_labels(&labels).is_none());
    }

    #[test]
    fn unparsed_and_non_positive_labels_are_ignored() {
        let mut labels: Vec<AxisLabel> = (0..5).map(|i| {
            let y = i as f32 * 40.0;
            label(y, 200.0 - f64::from(y) * 0.4)
        }).collect();
        labels.push(AxisLabel { text: "09:30".into(), value: None, y: 250.0, confidence: 0.9 });
        labels.push(label(260.0, -5.0));
        let calibration = from_axis_labels(&labels).expect("fit");
        assert_eq!(calibration.ticks_used, 5);
    }

    #[test]
    fn user_bounds_map_the_panel_ends() {
        let calibration = from_bounds(10.0, 120.0, 410.0, 80.0, ScaleKind::Linear).expect("bounds");
        assert_eq!(calibration.source, CalibrationSource::UserSupplied);
        assert!((calibration.price_at(10.0) - 120.0).abs() < 1e-9);
        assert!((calibration.price_at(410.0) - 80.0).abs() < 1e-9);
        assert!((calibration.price_at(210.0) - 100.0).abs() < 1e-9);
        assert!(calibration.is_usable(10.0, 410.0));
    }

    #[test]
    fn user_bounds_reject_impossible_input() {
        assert!(from_bounds(10.0, 80.0, 410.0, 120.0, ScaleKind::Linear).is_err(), "inverted");
        assert!(from_bounds(10.0, 120.0, 10.4, 80.0, ScaleKind::Linear).is_err(), "same row");
        assert!(from_bounds(10.0, 120.0, 410.0, 0.0, ScaleKind::Logarithmic).is_err(), "log needs > 0");
        assert!(from_bounds(10.0, f64::NAN, 410.0, 80.0, ScaleKind::Linear).is_err(), "non-finite");
    }

    #[test]
    fn log_bounds_interpolate_geometrically() {
        let calibration = from_bounds(0.0, 1000.0, 100.0, 10.0, ScaleKind::Logarithmic).expect("bounds");
        assert!((calibration.price_at(50.0) - 100.0).abs() < 1e-6, "geometric midpoint");
    }
}
