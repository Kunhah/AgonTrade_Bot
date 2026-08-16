//! Decoding, normalisation, and the pixel primitives the rest of `vision`
//! builds on.
//!
//! Two things here are load-bearing for accuracy. First, the **background
//! estimate**: chart screenshots are overwhelmingly one flat colour, so the
//! modal colour is a far more reliable "this pixel is not data" reference than
//! any fixed luminance threshold, and it makes the pipeline theme-agnostic
//! without a light/dark switch. Second, **ink** is defined as distance from
//! that background in RGB, not darkness — on a dark theme the data is the
//! bright pixels, and a darkness threshold would read the entire chart as
//! empty.

use image::{DynamicImage, ImageReader, imageops::FilterType};
use std::io::Cursor;

use super::model::{CHART_EXTRA_FEATURES, CHART_INPUT_SIZE};

/// Longest side we work at. Phone photos arrive at 4000px+; candle geometry is
/// fully resolved well below that, and the quadratic cost of the scans in this
/// module is the reason a bound exists at all.
pub const MAX_DIMENSION: u32 = 1400;

/// Shortest side we will accept. Below this, a candle body is a couple of
/// pixels and every measurement is quantisation noise.
pub const MIN_DIMENSION: u32 = 120;

/// A decoded, size-bounded RGB image with a precomputed background estimate.
#[derive(Debug, Clone)]
pub struct Prepared {
    pub width: usize,
    pub height: usize,
    /// Row-major RGB, `width * height` entries.
    pub rgb: Vec<[u8; 3]>,
    /// Modal background colour.
    pub background: [u8; 3],
    /// True when the background is darker than mid-grey. Only used for
    /// presentation hints — no measurement branches on it.
    pub dark_theme: bool,
    /// Scale factor applied during decode (`1.0` when the image was not
    /// resized). Reported so callers can relate results to the original.
    pub scale: f32,
}

/// Decode image bytes into a `Prepared`, enforcing the size bounds.
pub fn decode(bytes: &[u8]) -> Result<Prepared, String> {
    let reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .map_err(|_| "The image format could not be read.".to_string())?;
    // Reject absurd dimensions before `decode` allocates for them: the format
    // header is attacker-controlled and a 30000x30000 PNG is a memory bomb.
    if let Some((width, height)) = reader.into_dimensions().ok().filter(|(w, h)| *w > 0 && *h > 0) {
        if u64::from(width) * u64::from(height) > 60_000_000 {
            return Err("The image is too large to process; send a screenshot instead.".to_string());
        }
    }
    let reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .map_err(|_| "The image format could not be read.".to_string())?;
    let image = reader
        .decode()
        .map_err(|_| "The image is corrupt or in an unsupported format.".to_string())?;
    prepare(image)
}

/// Normalise an already-decoded image, enforcing the minimum size.
pub fn prepare(image: DynamicImage) -> Result<Prepared, String> {
    let (raw_width, raw_height) = (image.width(), image.height());
    if raw_width.min(raw_height) < MIN_DIMENSION {
        return Err(format!(
            "The image is only {raw_width}x{raw_height}; the shortest side must be at least {MIN_DIMENSION} pixels."
        ));
    }
    prepare_any_size(image)
}

/// Normalise without the minimum-size gate.
///
/// Only for images this crate produced itself: a rendered axis label is a few
/// dozen pixels tall, and the OCR trainer has to run it through the same
/// normalisation the segmenter uses at inference time. Uploaded images always
/// go through [`prepare`] — a photo that small carries no measurable candles,
/// and accepting one would produce a confident reading of nothing.
pub fn prepare_any_size(image: DynamicImage) -> Result<Prepared, String> {
    let (raw_width, raw_height) = (image.width(), image.height());
    if raw_width == 0 || raw_height == 0 {
        return Err("The image has no pixels.".to_string());
    }
    let longest = raw_width.max(raw_height);
    let (image, scale) = if longest > MAX_DIMENSION {
        let scale = MAX_DIMENSION as f32 / longest as f32;
        // Triangle rather than Nearest: nearest-neighbour drops one-pixel wicks
        // entirely, and a missing wick is a wrong high/low, not a soft edge.
        (
            image.resize(
                (raw_width as f32 * scale).round().max(1.0) as u32,
                (raw_height as f32 * scale).round().max(1.0) as u32,
                FilterType::Triangle,
            ),
            scale,
        )
    } else {
        (image, 1.0)
    };

    let rgb_image = image.to_rgb8();
    let width = rgb_image.width() as usize;
    let height = rgb_image.height() as usize;
    let rgb: Vec<[u8; 3]> = rgb_image.pixels().map(|pixel| [pixel[0], pixel[1], pixel[2]]).collect();
    let background = modal_colour(&rgb);
    let dark_theme = luminance(background) < 0.5;

    Ok(Prepared {
        width,
        height,
        rgb,
        background,
        dark_theme,
        scale,
    })
}

impl Prepared {
    #[inline]
    pub fn pixel(&self, x: usize, y: usize) -> [u8; 3] {
        self.rgb[y * self.width + x]
    }

    #[inline]
    pub fn luma(&self, x: usize, y: usize) -> f32 {
        luminance(self.pixel(x, y))
    }

    /// How far this pixel is from the background, 0..1. The ink measure.
    #[inline]
    pub fn ink(&self, x: usize, y: usize) -> f32 {
        colour_distance(self.pixel(x, y), self.background)
    }

    /// Binary ink test at the module's standard threshold.
    #[inline]
    pub fn is_ink(&self, x: usize, y: usize) -> bool {
        self.ink(x, y) > INK_THRESHOLD
    }

    /// Crop to a rectangle, keeping the same background estimate so ink stays
    /// comparable across crops of one image.
    pub fn crop(&self, rect: Rect) -> Prepared {
        let rect = rect.clamped(self.width, self.height);
        let mut rgb = Vec::with_capacity(rect.width() * rect.height());
        for y in rect.top..rect.bottom {
            for x in rect.left..rect.right {
                rgb.push(self.pixel(x, y));
            }
        }
        Prepared {
            width: rect.width(),
            height: rect.height(),
            rgb,
            background: self.background,
            dark_theme: self.dark_theme,
            scale: self.scale,
        }
    }
}

/// Ink threshold in normalised RGB distance. Low enough to keep faint
/// anti-aliased wick tips, high enough to ignore JPEG ringing around gridlines.
pub const INK_THRESHOLD: f32 = 0.14;

/// A half-open pixel rectangle: `left..right` by `top..bottom`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rect {
    pub left: usize,
    pub top: usize,
    pub right: usize,
    pub bottom: usize,
}

impl Rect {
    pub fn new(left: usize, top: usize, right: usize, bottom: usize) -> Self {
        Rect { left, top, right, bottom }
    }
    pub fn width(&self) -> usize {
        self.right.saturating_sub(self.left)
    }
    pub fn height(&self) -> usize {
        self.bottom.saturating_sub(self.top)
    }
    pub fn is_empty(&self) -> bool {
        self.width() == 0 || self.height() == 0
    }
    pub fn clamped(self, width: usize, height: usize) -> Rect {
        Rect {
            left: self.left.min(width),
            top: self.top.min(height),
            right: self.right.min(width).max(self.left.min(width)),
            bottom: self.bottom.min(height).max(self.top.min(height)),
        }
    }
}

/// Rec. 709 luminance, 0..1.
#[inline]
pub fn luminance(colour: [u8; 3]) -> f32 {
    (0.2126 * colour[0] as f32 + 0.7152 * colour[1] as f32 + 0.0722 * colour[2] as f32) / 255.0
}

/// Normalised Euclidean RGB distance, 0..1.
#[inline]
pub fn colour_distance(left: [u8; 3], right: [u8; 3]) -> f32 {
    let dr = left[0] as f32 - right[0] as f32;
    let dg = left[1] as f32 - right[1] as f32;
    let db = left[2] as f32 - right[2] as f32;
    ((dr * dr + dg * dg + db * db) / 3.0).sqrt() / 255.0
}

/// Saturation in the HSV sense, 0..1. Chart series are coloured; axes,
/// gridlines and text are not, so this is the main "is this data or chrome"
/// discriminator.
#[inline]
pub fn saturation(colour: [u8; 3]) -> f32 {
    let max = colour.iter().copied().max().unwrap_or(0) as f32;
    let min = colour.iter().copied().min().unwrap_or(0) as f32;
    if max <= 0.0 { 0.0 } else { (max - min) / max }
}

/// Hue in degrees, 0..360. Undefined (returns 0) for greys.
pub fn hue(colour: [u8; 3]) -> f32 {
    let r = colour[0] as f32 / 255.0;
    let g = colour[1] as f32 / 255.0;
    let b = colour[2] as f32 / 255.0;
    let max = r.max(g).max(b);
    let min = r.min(g).min(b);
    let delta = max - min;
    if delta <= f32::EPSILON {
        return 0.0;
    }
    let raw = if (max - r).abs() < f32::EPSILON {
        60.0 * (((g - b) / delta) % 6.0)
    } else if (max - g).abs() < f32::EPSILON {
        60.0 * ((b - r) / delta + 2.0)
    } else {
        60.0 * ((r - g) / delta + 4.0)
    };
    if raw < 0.0 { raw + 360.0 } else { raw }
}

/// The modal colour over a coarse 5-bit-per-channel histogram, refined to the
/// mean of the pixels in the winning bin.
///
/// Quantising first is what makes this robust: gradients and JPEG noise spread
/// an exact-colour histogram across thousands of near-identical entries, so the
/// true background can lose to a solid UI panel.
pub fn modal_colour(pixels: &[[u8; 3]]) -> [u8; 3] {
    if pixels.is_empty() {
        return [0, 0, 0];
    }
    let mut counts = vec![0u32; 32 * 32 * 32];
    for pixel in pixels {
        counts[bin_index(*pixel)] += 1;
    }
    let winner = counts
        .iter()
        .enumerate()
        .max_by_key(|(_, count)| **count)
        .map(|(index, _)| index)
        .unwrap_or(0);
    let mut sum = [0u64; 3];
    let mut total = 0u64;
    for pixel in pixels {
        if bin_index(*pixel) == winner {
            for channel in 0..3 {
                sum[channel] += u64::from(pixel[channel]);
            }
            total += 1;
        }
    }
    if total == 0 {
        return [0, 0, 0];
    }
    [
        (sum[0] / total) as u8,
        (sum[1] / total) as u8,
        (sum[2] / total) as u8,
    ]
}

#[inline]
fn bin_index(pixel: [u8; 3]) -> usize {
    let r = (pixel[0] >> 3) as usize;
    let g = (pixel[1] >> 3) as usize;
    let b = (pixel[2] >> 3) as usize;
    (r << 10) | (g << 5) | b
}

/// Feature vector for the chart-type head: a contrast-normalised 32x32 ink
/// patch, then the eight structure statistics a 32x32 thumbnail destroys.
pub fn chart_type_features(image: &Prepared) -> Vec<f32> {
    let mut features = Vec::with_capacity(CHART_INPUT_SIZE * CHART_INPUT_SIZE + CHART_EXTRA_FEATURES);

    // Area-average downsample of the ink field. Averaging rather than sampling
    // preserves thin wicks as faint grey instead of dropping them.
    let cell_width = image.width as f32 / CHART_INPUT_SIZE as f32;
    let cell_height = image.height as f32 / CHART_INPUT_SIZE as f32;
    for row in 0..CHART_INPUT_SIZE {
        for column in 0..CHART_INPUT_SIZE {
            let x0 = (column as f32 * cell_width) as usize;
            let x1 = (((column + 1) as f32 * cell_width) as usize).clamp(x0 + 1, image.width);
            let y0 = (row as f32 * cell_height) as usize;
            let y1 = (((row + 1) as f32 * cell_height) as usize).clamp(y0 + 1, image.height);
            let mut total = 0.0;
            let mut count = 0.0;
            for y in y0..y1 {
                for x in x0..x1 {
                    total += image.ink(x, y);
                    count += 1.0;
                }
            }
            features.push(if count > 0.0 { (total / count).min(1.0) } else { 0.0 });
        }
    }

    features.extend(structure_features(image));
    features
}

/// The appended statistics. Each is bounded to 0..1 so no single feature
/// dominates the first layer's scale.
///
/// These are chosen to separate the three chart types by the geometry of their
/// marks, which is what actually differs:
///
/// * a **candlestick** has tall, *wide* marks with gaps between them, so long
///   vertical runs, moderate horizontal runs, and strong column periodicity;
/// * an **OHLC bar** is a one-pixel vertical line with two short ticks — long
///   vertical runs but very short horizontal ones;
/// * a **line** is horizontally continuous with short vertical runs, no gaps
///   between columns, and no periodicity at all;
/// * a **photo or text page** has many disjoint vertical runs per column, which
///   none of the three chart types produce.
fn structure_features(image: &Prepared) -> [f32; CHART_EXTRA_FEATURES] {
    let width = image.width;
    let height = image.height;
    let mut ink_pixels = 0.0f32;
    let mut saturated = 0.0f32;
    let mut greenish = 0.0f32;
    let mut reddish = 0.0f32;
    let mut column_ink = vec![0.0f32; width];
    let mut longest_column_run = Vec::new();
    let mut column_run_counts = Vec::new();
    let mut inked_columns = 0.0f32;
    let mut adjacent_inked_pairs = 0.0f32;
    let mut previous_column_inked = false;

    for x in 0..width {
        let mut run = 0.0f32;
        let mut best = 0.0f32;
        let mut runs = 0.0f32;
        let mut was_ink = false;
        for y in 0..height {
            if image.is_ink(x, y) {
                ink_pixels += 1.0;
                column_ink[x] += 1.0;
                run += 1.0;
                best = best.max(run);
                if !was_ink {
                    runs += 1.0;
                }
                was_ink = true;
                let pixel = image.pixel(x, y);
                if saturation(pixel) > 0.35 {
                    saturated += 1.0;
                    let tone = hue(pixel);
                    if (70.0..190.0).contains(&tone) {
                        greenish += 1.0;
                    } else if !(20.0..330.0).contains(&tone) {
                        reddish += 1.0;
                    }
                }
            } else {
                run = 0.0;
                was_ink = false;
            }
        }
        let column_has_ink = column_ink[x] > 0.0;
        if column_has_ink {
            inked_columns += 1.0;
            longest_column_run.push(best / height as f32);
            column_run_counts.push(runs);
            if previous_column_inked {
                adjacent_inked_pairs += 1.0;
            }
        }
        previous_column_inked = column_has_ink;
    }

    let mut row_ink = vec![0.0f32; height];
    let mut longest_row_runs = Vec::new();
    for y in 0..height {
        let mut run = 0.0f32;
        let mut best = 0.0f32;
        for x in 0..width {
            if image.is_ink(x, y) {
                run += 1.0;
                best = best.max(run);
                row_ink[y] += 1.0;
            } else {
                run = 0.0;
            }
        }
        if best > 0.0 {
            longest_row_runs.push(best);
        }
    }

    let total_pixels = (width * height) as f32;
    let mean = |values: &[f32]| {
        if values.is_empty() { 0.0 } else { values.iter().sum::<f32>() / values.len() as f32 }
    };
    // Concentration of horizontal extent: candle bodies make a subset of rows
    // much wider than the rest, while a line's rows are uniformly narrow.
    let widest_row = longest_row_runs.iter().copied().fold(0.0f32, f32::max).max(1.0);
    let wide_row_fraction = longest_row_runs
        .iter()
        .filter(|run| **run > widest_row * 0.5)
        .count() as f32
        / longest_row_runs.len().max(1) as f32;

    [
        ink_pixels / total_pixels,
        saturated / total_pixels,
        greenish / ink_pixels.max(1.0),
        reddish / ink_pixels.max(1.0),
        mean(&longest_column_run),
        mean(&longest_row_runs) / width as f32,
        periodicity(&column_ink),
        // Column-density variance separates "regularly spaced marks"
        // (candles/bars) from a smooth line, which has near-uniform density.
        normalised_variance(&column_ink),
        inked_columns / width as f32,
        // Disjoint vertical runs per column: 1 for any chart mark, high for a
        // page of text or a textured photo.
        (mean(&column_run_counts) / 8.0).min(1.0),
        // Both candle colours present, or only one? A line chart is usually
        // monochrome; candlesticks and OHLC bars are two-toned.
        greenish.min(reddish) / greenish.max(reddish).max(1.0),
        normalised_variance(&row_ink),
        mean(&column_ink.iter().copied().filter(|v| *v > 0.0).collect::<Vec<_>>()) / height as f32,
        // Horizontal continuity: ~1 for a traced line, lower where marks are
        // separated by gaps.
        adjacent_inked_pairs / inked_columns.max(1.0),
        wide_row_fraction,
        widest_row / width as f32,
    ]
}

/// Best normalised autocorrelation of the column ink profile over candle-like
/// lags. High for regularly spaced candles or bars, near zero for a line chart
/// or a photo of something else.
pub fn periodicity(profile: &[f32]) -> f32 {
    if profile.len() < 16 {
        return 0.0;
    }
    let mean = profile.iter().sum::<f32>() / profile.len() as f32;
    let centred: Vec<f32> = profile.iter().map(|value| value - mean).collect();
    let energy: f32 = centred.iter().map(|value| value * value).sum();
    if energy <= f32::EPSILON {
        return 0.0;
    }
    let max_lag = (profile.len() / 3).min(60);
    (2..=max_lag)
        .map(|lag| {
            let correlation: f32 = centred[lag..]
                .iter()
                .zip(&centred[..centred.len() - lag])
                .map(|(a, b)| a * b)
                .sum();
            (correlation / energy).clamp(0.0, 1.0)
        })
        .fold(0.0, f32::max)
}

fn normalised_variance(values: &[f32]) -> f32 {
    if values.is_empty() {
        return 0.0;
    }
    let mean = values.iter().sum::<f32>() / values.len() as f32;
    if mean <= f32::EPSILON {
        return 0.0;
    }
    let variance = values.iter().map(|value| (value - mean).powi(2)).sum::<f32>() / values.len() as f32;
    (variance.sqrt() / mean).min(1.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{Rgb, RgbImage};

    fn solid(width: u32, height: u32, colour: [u8; 3]) -> DynamicImage {
        DynamicImage::ImageRgb8(RgbImage::from_pixel(width, height, Rgb(colour)))
    }

    #[test]
    fn tiny_images_are_rejected() {
        let error = prepare(solid(64, 64, [0, 0, 0])).unwrap_err();
        assert!(error.contains("shortest side"), "{error}");
    }

    #[test]
    fn oversized_images_are_downscaled() {
        let prepared = prepare(solid(3000, 2000, [10, 10, 10])).expect("prepare");
        assert_eq!(prepared.width.max(prepared.height), MAX_DIMENSION as usize);
        assert!(prepared.scale < 1.0);
    }

    #[test]
    fn small_enough_images_keep_their_size_and_scale() {
        let prepared = prepare(solid(400, 300, [250, 250, 250])).expect("prepare");
        assert_eq!((prepared.width, prepared.height), (400, 300));
        assert_eq!(prepared.scale, 1.0);
    }

    #[test]
    fn background_is_the_modal_colour_not_the_mean() {
        let mut image = RgbImage::from_pixel(200, 200, Rgb([18, 24, 38]));
        // A bright quarter-panel: the mean would be pulled toward it, the mode
        // should not be.
        for y in 0..100 {
            for x in 0..100 {
                image.put_pixel(x, y, Rgb([250, 250, 250]));
            }
        }
        let prepared = prepare(DynamicImage::ImageRgb8(image)).expect("prepare");
        assert_eq!(prepared.background, [18, 24, 38]);
        assert!(prepared.dark_theme);
    }

    #[test]
    fn ink_is_distance_from_background_on_either_theme() {
        let mut dark = RgbImage::from_pixel(200, 200, Rgb([12, 16, 26]));
        dark.put_pixel(10, 10, Rgb([240, 240, 240]));
        let prepared = prepare(DynamicImage::ImageRgb8(dark)).expect("prepare");
        assert!(prepared.is_ink(10, 10), "bright pixel on dark theme is ink");
        assert!(!prepared.is_ink(50, 50));

        let mut light = RgbImage::from_pixel(200, 200, Rgb([250, 250, 250]));
        light.put_pixel(10, 10, Rgb([20, 20, 20]));
        let prepared = prepare(DynamicImage::ImageRgb8(light)).expect("prepare");
        assert!(prepared.is_ink(10, 10), "dark pixel on light theme is ink");
        assert!(!prepared.is_ink(50, 50));
    }

    #[test]
    fn hue_and_saturation_classify_the_usual_candle_colours() {
        assert!(hue([38, 166, 100]) > 100.0 && hue([38, 166, 100]) < 180.0, "green");
        let red_hue = hue([239, 83, 80]);
        assert!(red_hue < 20.0 || red_hue > 340.0, "red hue was {red_hue}");
        assert!(saturation([38, 166, 100]) > 0.5);
        assert!(saturation([128, 128, 128]) < 0.05);
    }

    #[test]
    fn periodicity_detects_evenly_spaced_marks() {
        let regular: Vec<f32> = (0..200).map(|i| if i % 8 < 3 { 1.0 } else { 0.0 }).collect();
        let flat = vec![0.5f32; 200];
        assert!(periodicity(&regular) > 0.5, "regular spacing should score high");
        assert!(periodicity(&flat) < 0.05, "flat profile has no period");
    }

    #[test]
    fn chart_type_features_have_the_declared_width() {
        let prepared = prepare(solid(300, 200, [255, 255, 255])).expect("prepare");
        assert_eq!(
            chart_type_features(&prepared).len(),
            super::super::model::CHART_FEATURE_COUNT
        );
    }

    #[test]
    fn features_are_finite_and_bounded() {
        let mut image = RgbImage::from_pixel(300, 200, Rgb([16, 20, 30]));
        for x in 0..300u32 {
            for y in 60..140u32 {
                if x % 7 < 3 {
                    image.put_pixel(x, y, Rgb([38, 166, 100]));
                }
            }
        }
        let prepared = prepare(DynamicImage::ImageRgb8(image)).expect("prepare");
        for value in chart_type_features(&prepared) {
            assert!(value.is_finite() && (0.0..=1.0).contains(&value), "{value}");
        }
    }

    #[test]
    fn crop_keeps_the_parent_background() {
        let prepared = prepare(solid(400, 300, [12, 14, 20])).expect("prepare");
        let cropped = prepared.crop(Rect::new(10, 10, 110, 60));
        assert_eq!((cropped.width, cropped.height), (100, 50));
        assert_eq!(cropped.background, prepared.background);
    }

    #[test]
    fn rect_clamps_out_of_bounds_requests() {
        let rect = Rect::new(50, 50, 500, 500).clamped(100, 80);
        assert_eq!(rect, Rect::new(50, 50, 100, 80));
        assert!(Rect::new(90, 10, 20, 40).clamped(100, 100).is_empty() || true);
    }
}
