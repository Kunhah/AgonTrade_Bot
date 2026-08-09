//! Geometry: finding the plot, the candles, and the volume panel.
//!
//! This half of the reader is deliberately *not* learned. "Where is the top of
//! this candle" is a measurement, and a measurement should be reproducible,
//! inspectable, and explainable in one sentence — none of which a regression
//! head over pixels would be. The model is used where it belongs: deciding what
//! kind of picture arrived, and reading the numerals on the axis.
//!
//! The pipeline:
//!
//! 1. **Palette.** Cluster the saturated ink into at most two series colours.
//!    This is what keeps a moving-average overlay, a legend chip or an
//!    indicator subplot from being measured as candle geometry.
//! 2. **Panels.** Project the series mask onto rows; the tallest band is the
//!    price panel and a short band beneath it is the volume panel.
//! 3. **Columns.** Project onto columns inside the price panel; runs of ink are
//!    candles. When candles touch, fall back to a pitch estimated by
//!    autocorrelation rather than reporting one enormous bar.
//! 4. **Bars.** Per candle, the full ink extent is high/low and the rows that
//!    span the candle's width are the body. Testing *width* rather than
//!    fill is what makes hollow (outline) candles read correctly.
//!
//! Every step contributes to a quality score, and the score is reported rather
//! than used to silently suppress a bad reading.

use super::image_ops::{INK_THRESHOLD, Prepared, Rect, colour_distance, hue, saturation};

/// Fraction of a candle's width a row must span to count as body rather than
/// wick. Bodies are typically 3-8x the wick width, so this separates them
/// cleanly while tolerating anti-aliased edges.
const BODY_WIDTH_RATIO: f32 = 0.6;
/// Minimum candles for a reading to be worth publishing. Below this the
/// scanner's indicators cannot be computed anyway.
pub const MIN_BARS_DETECTED: usize = 12;
/// Upper bound on candles read from one image. Beyond this the marks are
/// sub-pixel and the "bars" are resampling artifacts.
pub const MAX_BARS_DETECTED: usize = 600;
/// How close a pixel must be to a palette colour to be attributed to it.
///
/// Wide enough to catch the anti-aliased candle edge and the *washed-out* tint
/// charting apps use for volume bars (typically the candle colour at ~50%
/// opacity over the background), which are genuine series pixels. Still far
/// narrower than the distance between any common bullish and bearish pair, so
/// the two sides never merge.
const PALETTE_TOLERANCE: f32 = 0.30;
/// Saturation above which a pixel may vote for a palette colour.
const SERIES_SATURATION: f32 = 0.30;
/// Saturation a pixel needs to enter the series mask.
///
/// This is what keeps chrome out, and it has to be a separate test from the
/// colour match: axis text and gridlines are drawn as a *grey* offset from the
/// background, and a mid-grey is closer to a green candle than the palette
/// tolerance alone would like. Colour tells us which side a pixel is on;
/// saturation tells us whether it is data at all. Lower than the voting
/// threshold so washed-out volume bars still qualify.
const MASK_SATURATION: f32 = 0.18;
/// Ink distance a pixel needs before it may *vote* for a palette colour.
///
/// Higher than the mask threshold on purpose. Anti-aliased halo pixels sit
/// between the background and the candle, and on a blurred photo there are
/// enough of them to out-vote the candle interiors — which is how a red chart
/// ends up with a pink "bullish" colour. Only confident pixels get a vote;
/// the halo is still admitted to the mask afterwards.
const PALETTE_VOTE_INK: f32 = 0.35;
/// Minimum `green - red` for a colour to read as bullish (and its negation for
/// bearish). Every mainstream theme puts up on the green/teal/blue side and
/// down on the red/orange side; this is that convention, expressed as the one
/// channel comparison that survives all of them.
const DIRECTION_TONE_MARGIN: i32 = 10;
/// A candlestick chart is mostly empty space. Above this fill fraction the
/// "plot area" is a photo, a solid panel, or a gradient — not a chart.
const MAX_PLOT_FILL: f32 = 0.45;
/// Median disjoint vertical ink runs per candle slice, above which the picture
/// is not a candlestick chart.
///
/// A candle is one unbroken mark from high to low, so a real chart sits at 1.
/// A page of text — the hard negative, since it has chart-like ink density and
/// column structure — puts one run per text line under every column, and lands
/// far above this. Fill alone does not separate the two.
const MAX_MEDIAN_SEGMENTS: f32 = 2.0;

/// The one or two colours the series is drawn in.
#[derive(Debug, Clone, Default)]
pub struct SeriesPalette {
    pub bullish: Option<[u8; 3]>,
    pub bearish: Option<[u8; 3]>,
    /// True when no saturated cluster was found and the mask fell back to all
    /// ink — a greyscale or single-colour chart.
    pub monochrome: bool,
}

impl SeriesPalette {
    /// `Some(true)` for bullish, `Some(false)` for bearish, `None` when the
    /// pixel is not series data.
    fn classify(&self, pixel: [u8; 3]) -> Option<bool> {
        let bullish_distance = self.bullish.map(|colour| colour_distance(pixel, colour));
        let bearish_distance = self.bearish.map(|colour| colour_distance(pixel, colour));
        match (bullish_distance, bearish_distance) {
            (Some(up), Some(down)) if up.min(down) <= PALETTE_TOLERANCE => Some(up <= down),
            (Some(up), None) if up <= PALETTE_TOLERANCE => Some(true),
            (None, Some(down)) if down <= PALETTE_TOLERANCE => Some(false),
            _ => None,
        }
    }
}

/// Find the series colours by binning saturated ink and keeping the two most
/// populous, well-separated clusters.
pub fn detect_palette(image: &Prepared) -> SeriesPalette {
    let mut counts: std::collections::HashMap<usize, (u32, [u64; 3])> = std::collections::HashMap::new();
    let mut saturated_total = 0u64;
    for y in 0..image.height {
        for x in 0..image.width {
            let pixel = image.pixel(x, y);
            if image.ink(x, y) < PALETTE_VOTE_INK || saturation(pixel) < SERIES_SATURATION {
                continue;
            }
            saturated_total += 1;
            let key = ((pixel[0] >> 4) as usize) << 8 | ((pixel[1] >> 4) as usize) << 4 | (pixel[2] >> 4) as usize;
            let entry = counts.entry(key).or_insert((0, [0; 3]));
            entry.0 += 1;
            for channel in 0..3 {
                entry.1[channel] += u64::from(pixel[channel]);
            }
        }
    }

    // Too little colour to be a coloured chart — treat every ink pixel as
    // series data and resolve direction from body fill instead.
    if saturated_total * 500 < (image.width * image.height) as u64 {
        return SeriesPalette { monochrome: true, ..SeriesPalette::default() };
    }

    let mut clusters: Vec<(u32, [u8; 3])> = counts
        .into_values()
        .map(|(count, sums)| {
            let total = u64::from(count).max(1);
            (
                count,
                [
                    (sums[0] / total) as u8,
                    (sums[1] / total) as u8,
                    (sums[2] / total) as u8,
                ],
            )
        })
        .collect();
    clusters.sort_by(|left, right| right.0.cmp(&left.0));

    // Pick the most populous cluster *within each direction family* rather
    // than the two most populous clusters overall.
    //
    // Taking the global top two fails on the two configurations that matter
    // most: a hollow-candle theme, where bullish candles are outlines and so
    // contribute a fraction of the pixels that filled bearish bodies do, and a
    // chart with a volume panel, whose washed-out bars form a large cluster of
    // the *same* hue as the candles they belong to. Both end up with two
    // shades of one colour and no opposite side. Splitting by `g - r` first
    // makes the choice structural instead of a popularity contest.
    let floor = (saturated_total / 200).max(20) as u32;
    let best_in_family = |wants_bullish: bool| -> Option<[u8; 3]> {
        clusters
            .iter()
            .find(|(count, colour)| {
                let tone = colour[1] as i32 - colour[0] as i32;
                *count >= floor
                    && if wants_bullish {
                        tone > DIRECTION_TONE_MARGIN
                    } else {
                        tone < -DIRECTION_TONE_MARGIN
                    }
            })
            .map(|(_, colour)| *colour)
    };

    match (best_in_family(true), best_in_family(false)) {
        (None, None) => match clusters.first() {
            // A coloured chart with no green/red split at all — a single-hue
            // theme. Place it by hue and let body fill decide direction.
            Some((count, colour)) if *count >= floor => {
                let tone = hue(*colour);
                if (70.0..200.0).contains(&tone) {
                    SeriesPalette { bullish: Some(*colour), bearish: None, monochrome: false }
                } else {
                    SeriesPalette { bullish: None, bearish: Some(*colour), monochrome: false }
                }
            }
            _ => SeriesPalette { monochrome: true, ..SeriesPalette::default() },
        },
        (bullish, bearish) => SeriesPalette { bullish, bearish, monochrome: false },
    }
}

/// Boolean series mask over the whole image.
pub fn series_mask(image: &Prepared, palette: &SeriesPalette) -> Vec<bool> {
    let mut mask = vec![false; image.width * image.height];
    for y in 0..image.height {
        for x in 0..image.width {
            let is_series = if palette.monochrome {
                image.is_ink(x, y)
            } else {
                let pixel = image.pixel(x, y);
                image.is_ink(x, y)
                    && saturation(pixel) >= MASK_SATURATION
                    && palette.classify(pixel).is_some()
            };
            mask[y * image.width + x] = is_series;
        }
    }
    mask
}

/// The panels found in one image.
#[derive(Debug, Clone)]
pub struct Panels {
    pub price: Rect,
    pub volume: Option<Rect>,
}

/// Split the series mask into a price panel and an optional volume panel.
///
/// Charting apps separate subpanels with a band of empty rows, so the row
/// projection of the series mask is where the cut belongs. Two details make
/// this reliable rather than merely plausible:
///
/// * The price panel is **grown outward from the heaviest band** rather than
///   taken as "everything above the volume panel". A photo leaves scattered
///   single-row specks — a noise-lifted pixel of axis text is enough — and
///   spanning first-to-last band lets one speck stretch the panel by a third of
///   the image, which rescales every price in the reading.
/// * The volume panel is found by *shape* (bars grounded on the panel floor,
///   spanning the plot width), not by being the bottom-most band, for the same
///   reason: it frequently is not the bottom-most band.
pub fn detect_panels(image: &Prepared, mask: &[bool]) -> Option<Panels> {
    let row_counts: Vec<usize> = (0..image.height)
        .map(|y| (0..image.width).filter(|x| mask[y * image.width + x]).count())
        .collect();
    // Any series pixel occupies its row.
    //
    // An earlier version required a minimum count here, to stop a stray pixel
    // bridging two panels. That was wrong in a way that quietly corrupted every
    // price: the top rows of a price panel contain only the single highest
    // wick, so a count floor trims exactly the extremes the reading is about,
    // and the panel's price range comes out too narrow. The mask is already
    // palette-filtered, so a bare "is there series ink here" test is the right
    // one, and panels are separated by the gap tolerance instead.
    let bands = contiguous_bands(&row_counts, 0);
    if bands.is_empty() {
        return None;
    }

    let mass = |band: &(usize, usize)| row_counts[band.0..band.1].iter().sum::<usize>();
    let grounded: Vec<bool> = bands.iter().map(|band| is_volume_like(image, mask, *band)).collect();

    // The core is the heaviest band that is *not* a grounded histogram.
    //
    // Heaviest overall would be wrong: a volume panel is solid bars, so it
    // routinely carries more ink than the sparse candles above it, and picking
    // it as the core makes the reader measure the volume histogram as if it
    // were the price series.
    let core = bands
        .iter()
        .enumerate()
        .filter(|(index, _)| !grounded[*index])
        .max_by_key(|(_, band)| mass(band))
        .or_else(|| bands.iter().enumerate().max_by_key(|(_, band)| band.1 - band.0))?
        .0;

    // The volume panel is the heaviest grounded histogram below the core.
    let volume_index = bands
        .iter()
        .enumerate()
        .filter(|(index, band)| *index != core && band.0 >= bands[core].1 && grounded[*index])
        .max_by_key(|(_, band)| mass(band))
        .map(|(index, _)| index);
    let volume_band = volume_index.map(|index| bands[index]);
    let floor = volume_band.map_or(image.height, |band| band.0);

    // Grow the price panel outward from the core, absorbing only bands close
    // enough to be part of the same plot. A genuine price gap leaves a few
    // empty rows; a stray speck sits far away.
    let merge_gap = (image.height / 50).max(6);
    let (mut top, mut bottom) = bands[core];
    loop {
        let mut grew = false;
        for (index, band) in bands.iter().enumerate() {
            if Some(index) == volume_index {
                continue;
            }
            if band.1 <= top && top - band.1 <= merge_gap {
                top = band.0;
                grew = true;
            } else if band.0 >= bottom && band.0 - bottom <= merge_gap && band.1 <= floor {
                bottom = band.1;
                grew = true;
            }
        }
        if !grew {
            break;
        }
    }
    let price_band = (top, bottom);
    if price_band.1 - price_band.0 < 20 {
        return None;
    }

    let price = with_column_extent(image, mask, price_band)?;
    let volume = volume_band.and_then(|band| with_column_extent(image, mask, band));
    Some(Panels { price, volume })
}

/// Runs of occupied rows, merging gaps up to `max_gap`.
fn contiguous_bands(counts: &[usize], max_gap: usize) -> Vec<(usize, usize)> {
    let mut bands: Vec<(usize, usize)> = Vec::new();
    let mut gap = 0usize;
    for (index, count) in counts.iter().enumerate() {
        if *count > 0 {
            match bands.last_mut() {
                Some(band) if gap <= max_gap => band.1 = index + 1,
                _ => bands.push((index, index + 1)),
            }
            gap = 0;
        } else {
            gap += 1;
        }
    }
    bands
}

/// True when nearly every inked column in the band reaches the band's floor —
/// the defining shape of a volume histogram, whose bars all start at zero.
///
/// The width test matters as much as the grounding test. Without it, the last
/// sliver of a price panel — a couple of columns belonging to whichever candle
/// printed the lowest low — is "grounded" too, and stripping it would quietly
/// discard the series' minimum.
fn is_volume_like(image: &Prepared, mask: &[bool], band: (usize, usize)) -> bool {
    if band.1 <= band.0 + 2 {
        return false;
    }
    let floor_rows = band.1.saturating_sub(2)..band.1;
    let mut inked_columns = 0usize;
    let mut grounded_columns = 0usize;
    for x in 0..image.width {
        if !(band.0..band.1).any(|y| mask[y * image.width + x]) {
            continue;
        }
        inked_columns += 1;
        if floor_rows.clone().any(|y| mask[y * image.width + x]) {
            grounded_columns += 1;
        }
    }
    inked_columns * 5 >= image.width && grounded_columns * 10 >= inked_columns * 7
}

/// Trim a row band to the columns that actually carry the series, discarding
/// the sparse tails a legend or watermark leaves behind.
fn with_column_extent(image: &Prepared, mask: &[bool], band: (usize, usize)) -> Option<Rect> {
    let column_counts: Vec<usize> = (0..image.width)
        .map(|x| (band.0..band.1).filter(|y| mask[y * image.width + x]).count())
        .collect();
    let total: usize = column_counts.iter().sum();
    if total == 0 {
        return None;
    }
    // Trim only isolated specks at the margins. An earlier 1% trim ate the
    // outermost candles on wide charts — a candle is well under one percent of
    // the panel's ink, so anything but a very small cut removes real bars.
    let cut = total / 1_000;
    let mut running = 0usize;
    let mut left = 0usize;
    for (index, count) in column_counts.iter().enumerate() {
        running += count;
        if running > cut {
            left = index;
            break;
        }
    }
    running = 0;
    let mut right = image.width;
    for (index, count) in column_counts.iter().enumerate().rev() {
        running += count;
        if running > cut {
            right = index + 1;
            break;
        }
    }
    (right > left).then(|| Rect::new(left, band.0, right, band.1))
}

/// One candle measured in pixels. Y grows downward, so `high_y <= low_y`.
#[derive(Debug, Clone, Copy)]
pub struct PixelBar {
    pub centre_x: f32,
    pub high_y: f32,
    pub low_y: f32,
    /// Top and bottom of the body. Equal for a doji.
    pub body_top_y: f32,
    pub body_bottom_y: f32,
    /// `Some(true)` = closed up. `None` when the colour was unresolvable.
    pub bullish: Option<bool>,
    /// Volume bar height in pixels. Relative units only — the volume axis is
    /// almost never labelled, so this can be compared between bars but never
    /// read as a quantity.
    pub volume_px: Option<f32>,
    /// How many disjoint vertical ink runs this slice contains. A candle is
    /// one continuous mark from its high to its low, so this is 1 for a real
    /// candle and climbs fast for anything else — see `MAX_MEDIAN_SEGMENTS`.
    pub vertical_segments: usize,
}

impl PixelBar {
    pub fn open_y(&self) -> f32 {
        match self.bullish {
            Some(true) => self.body_bottom_y,
            _ => self.body_top_y,
        }
    }
    pub fn close_y(&self) -> f32 {
        match self.bullish {
            Some(true) => self.body_top_y,
            _ => self.body_bottom_y,
        }
    }
}

/// What the geometry pass produced, including everything a caller needs to
/// judge how much to trust it.
#[derive(Debug, Clone)]
pub struct Geometry {
    pub bars: Vec<PixelBar>,
    pub panels: Panels,
    pub palette: SeriesPalette,
    /// Median gap between candle centres, in pixels.
    pub pitch_px: f32,
    /// 1.0 when candles are perfectly evenly spaced, falling toward 0 as the
    /// spacing scatters. Irregular spacing means the column split is wrong.
    pub pitch_regularity: f32,
    /// Bars whose extent touches a panel edge, and so may be clipped.
    pub clipped_bars: usize,
    /// True when candle runs merged and a pitch estimate had to be used.
    pub used_pitch_fallback: bool,
    /// Bars whose direction colour could not be resolved.
    pub unresolved_direction: usize,
}

/// Read candles out of the price panel.
pub fn read_candles(image: &Prepared, mask: &[bool], panels: &Panels, palette: &SeriesPalette) -> Option<Geometry> {
    let plot = panels.price;
    if plot.width() < MIN_BARS_DETECTED || plot.height() < 20 {
        return None;
    }
    let column_counts: Vec<usize> = (plot.left..plot.right)
        .map(|x| (plot.top..plot.bottom).filter(|y| mask[y * image.width + x]).count())
        .collect();

    // A chart is mostly background. A densely filled "plot area" is a photo, a
    // gradient, or a solid UI panel, and slicing it on an autocorrelation peak
    // would manufacture a plausible-looking series out of nothing.
    let fill = column_counts.iter().sum::<usize>() as f32 / (plot.width() * plot.height()) as f32;
    if fill > MAX_PLOT_FILL {
        return None;
    }

    let (slices, used_pitch_fallback) = split_into_candles(&column_counts);
    if slices.len() < MIN_BARS_DETECTED {
        return None;
    }

    let mut bars = Vec::with_capacity(slices.len());
    let mut clipped_bars = 0usize;
    let mut unresolved_direction = 0usize;
    for (start, end) in &slices {
        let x0 = plot.left + start;
        let x1 = plot.left + end;
        let Some(bar) = measure_candle(image, mask, palette, plot, x0, x1) else {
            continue;
        };
        if bar.high_y <= plot.top as f32 + 0.5 || bar.low_y >= plot.bottom as f32 - 1.5 {
            clipped_bars += 1;
        }
        if bar.bullish.is_none() {
            unresolved_direction += 1;
        }
        bars.push(bar);
    }
    if bars.len() < MIN_BARS_DETECTED {
        return None;
    }
    let segments: Vec<f32> = bars.iter().map(|bar| bar.vertical_segments as f32).collect();
    if median(&segments).unwrap_or(1.0) > MAX_MEDIAN_SEGMENTS {
        return None;
    }
    if bars.len() > MAX_BARS_DETECTED {
        // Keep the most recent window; that is the part every indicator and
        // setup detector actually reads.
        bars.drain(..bars.len() - MAX_BARS_DETECTED);
    }

    attach_volumes(image, mask, panels, &mut bars);

    let gaps: Vec<f32> = bars.windows(2).map(|pair| pair[1].centre_x - pair[0].centre_x).collect();
    let pitch_px = median(&gaps).unwrap_or(0.0);
    let pitch_regularity = if pitch_px > 0.0 && !gaps.is_empty() {
        let deviation = gaps.iter().map(|gap| (gap - pitch_px).abs()).sum::<f32>() / gaps.len() as f32;
        (1.0 - deviation / pitch_px).clamp(0.0, 1.0)
    } else {
        0.0
    };

    Some(Geometry {
        bars,
        panels: panels.clone(),
        palette: palette.clone(),
        pitch_px,
        pitch_regularity,
        clipped_bars,
        used_pitch_fallback,
        unresolved_direction,
    })
}

/// Split the column profile into per-candle spans.
///
/// The easy case is runs of ink separated by the gap charting apps leave
/// between candles. Blur, JPEG recompression and dense timeframes close some of
/// those gaps, so a handful of runs come back holding two or three candles.
///
/// The fix is to subdivide only the runs that are too wide, using the pitch the
/// *other* runs establish. Re-slicing the whole panel on a single estimated
/// pitch — the obvious alternative — throws away the alignment the clean runs
/// already give and, when the pitch estimate is off by a factor, silently
/// invents hundreds of bars out of one chart. Local subdivision cannot do that:
/// every slice still comes from ink that is actually there.
fn split_into_candles(column_counts: &[usize]) -> (Vec<(usize, usize)>, bool) {
    let runs = ink_runs(column_counts);
    if runs.len() < 3 {
        // Not enough separated marks to measure a pitch from. One long run is
        // the fully-merged case, where autocorrelation is all we have.
        return split_by_estimated_pitch(column_counts, &runs);
    }

    let widths: Vec<f32> = runs.iter().map(|(start, end)| (end - start) as f32).collect();
    let median_width = median(&widths).unwrap_or(1.0).max(1.0);
    // Pitch from centre-to-centre spacing. The median absorbs the wide runs:
    // a merged pair contributes one doubled gap, not a doubled median.
    let gaps: Vec<f32> = runs
        .windows(2)
        .map(|pair| (pair[1].0 + pair[1].1) as f32 / 2.0 - (pair[0].0 + pair[0].1) as f32 / 2.0)
        .collect();
    let pitch = median(&gaps).unwrap_or(median_width).max(1.0);

    let mut slices = Vec::with_capacity(runs.len());
    let mut subdivided = false;
    for (start, end) in runs {
        let width = (end - start) as f32;
        // How many candles this run plausibly holds. A run is only split when
        // it is clearly more than one pitch wide.
        let count = if width > pitch * 1.6 {
            ((width / pitch).round() as usize).max(2)
        } else {
            1
        };
        if count == 1 {
            slices.push((start, end));
            continue;
        }
        subdivided = true;
        for index in 0..count {
            let slice_start = start + index * (end - start) / count;
            let slice_end = (start + (index + 1) * (end - start) / count).max(slice_start + 1);
            slices.push((slice_start, slice_end.min(end)));
        }
    }
    if slices.len() < MIN_BARS_DETECTED {
        return split_by_estimated_pitch(column_counts, &slices);
    }
    (slices, subdivided)
}

/// Last resort for a chart with no usable gaps at all: cut the panel on the
/// dominant spacing found by autocorrelation.
fn split_by_estimated_pitch(
    column_counts: &[usize],
    fallback: &[(usize, usize)],
) -> (Vec<(usize, usize)>, bool) {
    let profile: Vec<f32> = column_counts.iter().map(|count| *count as f32).collect();
    let Some(pitch) = estimate_pitch(&profile) else {
        return (fallback.to_vec(), false);
    };
    let span = column_counts.len() as f32;
    let count = (span / pitch).round() as usize;
    if count < MIN_BARS_DETECTED || count > MAX_BARS_DETECTED {
        return (fallback.to_vec(), false);
    }
    let slices: Vec<(usize, usize)> = (0..count)
        .map(|index| {
            let start = (index as f32 * span / count as f32).round() as usize;
            let end = (((index + 1) as f32 * span / count as f32).round() as usize)
                .min(column_counts.len())
                .max(start + 1);
            (start, end)
        })
        .filter(|(start, end)| column_counts[*start..(*end).min(column_counts.len())].iter().any(|c| *c > 0))
        .collect();
    if slices.len() < MIN_BARS_DETECTED {
        return (fallback.to_vec(), false);
    }
    (slices, true)
}

fn ink_runs(column_counts: &[usize]) -> Vec<(usize, usize)> {
    let mut runs = Vec::new();
    let mut start: Option<usize> = None;
    for (index, count) in column_counts.iter().enumerate() {
        match (start, *count > 0) {
            (None, true) => start = Some(index),
            (Some(begin), false) => {
                runs.push((begin, index));
                start = None;
            }
            _ => {}
        }
    }
    if let Some(begin) = start {
        runs.push((begin, column_counts.len()));
    }
    runs
}

/// Dominant spacing in the column profile, by autocorrelation peak.
fn estimate_pitch(profile: &[f32]) -> Option<f32> {
    if profile.len() < 32 {
        return None;
    }
    let mean = profile.iter().sum::<f32>() / profile.len() as f32;
    let centred: Vec<f32> = profile.iter().map(|value| value - mean).collect();
    let energy: f32 = centred.iter().map(|value| value * value).sum();
    if energy <= f32::EPSILON {
        return None;
    }
    let max_lag = (profile.len() / MIN_BARS_DETECTED).max(3).min(80);
    let (best_lag, best_score) = (2..=max_lag)
        .map(|lag| {
            let correlation: f32 = centred[lag..]
                .iter()
                .zip(&centred[..centred.len() - lag])
                .map(|(a, b)| a * b)
                .sum();
            (lag, correlation / energy)
        })
        .max_by(|left, right| left.1.total_cmp(&right.1))?;
    // A weak peak means there is no regular spacing to find, and slicing on it
    // would manufacture bars that are not there.
    (best_score > 0.12).then_some(best_lag as f32)
}

/// Measure one candle from the mask inside `x0..x1`.
fn measure_candle(
    image: &Prepared,
    mask: &[bool],
    palette: &SeriesPalette,
    plot: Rect,
    x0: usize,
    x1: usize,
) -> Option<PixelBar> {
    let x1 = x1.min(plot.right).max(x0 + 1);
    let mut high_y = usize::MAX;
    let mut low_y = 0usize;
    let mut vertical_segments = 0usize;
    let mut previous_row_inked = false;
    let mut row_extent: Vec<(usize, usize, usize)> = Vec::new(); // (y, left, right)
    for y in plot.top..plot.bottom {
        let mut left = usize::MAX;
        let mut right = 0usize;
        let mut count = 0usize;
        for x in x0..x1 {
            if mask[y * image.width + x] {
                left = left.min(x);
                right = right.max(x);
                count += 1;
            }
        }
        if count == 0 {
            previous_row_inked = false;
            continue;
        }
        if !previous_row_inked {
            vertical_segments += 1;
        }
        previous_row_inked = true;
        high_y = high_y.min(y);
        low_y = low_y.max(y);
        row_extent.push((y, left, right));
    }
    if row_extent.is_empty() || high_y == usize::MAX {
        return None;
    }

    // Body rows are the ones spanning most of the candle's width. Testing
    // width, not fill, is what makes hollow candles measure correctly.
    let widest = row_extent.iter().map(|(_, left, right)| right - left + 1).max()?;
    let body_threshold = ((widest as f32) * BODY_WIDTH_RATIO).max(2.0);
    let body_rows: Vec<usize> = row_extent
        .iter()
        .filter(|(_, left, right)| (right - left + 1) as f32 >= body_threshold)
        .map(|(y, _, _)| *y)
        .collect();
    let (body_top, body_bottom) = match (body_rows.first(), body_rows.last()) {
        (Some(top), Some(bottom)) => (*top, *bottom),
        // No row is wide enough: a pure wick, or a candle only one pixel wide.
        // Treat the whole extent as the body rather than inventing one.
        _ => (high_y, low_y),
    };

    let bullish = resolve_direction(image, mask, palette, x0, x1, body_top, body_bottom, widest);

    Some(PixelBar {
        centre_x: (x0 + x1) as f32 / 2.0,
        high_y: high_y as f32,
        low_y: low_y as f32,
        body_top_y: body_top as f32,
        body_bottom_y: body_bottom as f32,
        bullish,
        volume_px: None,
        vertical_segments,
    })
}

/// Decide whether a candle closed up.
///
/// Coloured charts vote on the body's pixels. Monochrome charts fall back to
/// the hollow/filled convention, which is the only signal such a chart carries.
#[allow(clippy::too_many_arguments)]
fn resolve_direction(
    image: &Prepared,
    mask: &[bool],
    palette: &SeriesPalette,
    x0: usize,
    x1: usize,
    body_top: usize,
    body_bottom: usize,
    body_width: usize,
) -> Option<bool> {
    if !palette.monochrome {
        let mut up = 0usize;
        let mut down = 0usize;
        for y in body_top..=body_bottom {
            for x in x0..x1 {
                if !mask[y * image.width + x] {
                    continue;
                }
                match palette.classify(image.pixel(x, y)) {
                    Some(true) => up += 1,
                    Some(false) => down += 1,
                    None => {}
                }
            }
        }
        if up + down > 0 && up != down {
            return Some(up > down);
        }
        if palette.bullish.is_some() != palette.bearish.is_some() {
            // Only one series colour exists, so an unmatched body belongs to
            // the other side by elimination.
            return Some(palette.bullish.is_some());
        }
        return None;
    }

    // Monochrome: a body more than half empty inside is drawn hollow, which by
    // universal convention means it closed up.
    if body_bottom <= body_top + 2 || body_width < 3 {
        return None;
    }
    let mut interior = 0usize;
    let mut inked = 0usize;
    for y in body_top + 1..body_bottom {
        for x in x0 + 1..x1.saturating_sub(1) {
            interior += 1;
            if mask[y * image.width + x] {
                inked += 1;
            }
        }
    }
    (interior > 0).then(|| inked * 2 < interior)
}

/// Attach volume-bar heights from the volume panel, matched by x position.
fn attach_volumes(image: &Prepared, mask: &[bool], panels: &Panels, bars: &mut [PixelBar]) {
    let Some(panel) = panels.volume else { return };
    if panel.height() < 4 {
        return;
    }
    for bar in bars.iter_mut() {
        let centre = bar.centre_x.round() as usize;
        // Search a small window: the volume bar is centred under its candle but
        // may be a pixel narrower.
        let x0 = centre.saturating_sub(2).max(panel.left);
        let x1 = (centre + 3).min(panel.right);
        if x1 <= x0 {
            continue;
        }
        let mut top = None;
        for y in panel.top..panel.bottom {
            if (x0..x1).any(|x| mask[y * image.width + x]) {
                top = Some(y);
                break;
            }
        }
        bar.volume_px = top.map(|y| (panel.bottom - y) as f32);
    }
}

fn median(values: &[f32]) -> Option<f32> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f32::total_cmp);
    Some(sorted[sorted.len() / 2])
}

/// Read a line chart: aggregate the traced polyline into OHLC buckets.
///
/// A line chart carries only closes, so bucketing is the only honest way to
/// produce bars — and the result is labelled as such, because a "high" derived
/// from a close line is not the bar's true high.
pub fn read_line_series(image: &Prepared, mask: &[bool], panels: &Panels, buckets: usize) -> Option<Geometry> {
    let plot = panels.price;
    if plot.width() < MIN_BARS_DETECTED {
        return None;
    }
    let column_y: Vec<Option<f32>> = (plot.left..plot.right)
        .map(|x| {
            let rows: Vec<usize> = (plot.top..plot.bottom).filter(|y| mask[y * image.width + x]).collect();
            (!rows.is_empty()).then(|| rows.iter().sum::<usize>() as f32 / rows.len() as f32)
        })
        .collect();

    let buckets = buckets.clamp(MIN_BARS_DETECTED, MAX_BARS_DETECTED).min(plot.width());
    let mut bars = Vec::with_capacity(buckets);
    for index in 0..buckets {
        let start = index * column_y.len() / buckets;
        let end = ((index + 1) * column_y.len() / buckets).max(start + 1).min(column_y.len());
        let values: Vec<f32> = column_y[start..end].iter().copied().flatten().collect();
        if values.is_empty() {
            continue;
        }
        let first = values[0];
        let last = *values.last().expect("non-empty");
        bars.push(PixelBar {
            centre_x: plot.left as f32 + (start + end) as f32 / 2.0,
            high_y: values.iter().copied().fold(f32::INFINITY, f32::min),
            low_y: values.iter().copied().fold(f32::NEG_INFINITY, f32::max),
            body_top_y: first.min(last),
            body_bottom_y: first.max(last),
            // A line chart has no candle colour; direction comes from the
            // reconstructed open/close instead.
            bullish: Some(last <= first),
            volume_px: None,
            // A traced line is one mark per column by construction.
            vertical_segments: 1,
        });
    }
    if bars.len() < MIN_BARS_DETECTED {
        return None;
    }
    let pitch_px = plot.width() as f32 / bars.len() as f32;
    Some(Geometry {
        bars,
        panels: panels.clone(),
        palette: SeriesPalette::default(),
        pitch_px,
        pitch_regularity: 1.0,
        clipped_bars: 0,
        used_pitch_fallback: false,
        unresolved_direction: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vision::image_ops::prepare;
    use crate::vision::render::{SyntheticChart, render_chart};
    use crate::vision::rng::Rng;
    use image::DynamicImage;

    fn geometry_for(chart: &SyntheticChart) -> Option<(Prepared, Geometry)> {
        let prepared = prepare(DynamicImage::ImageRgb8(chart.image.clone())).ok()?;
        let palette = detect_palette(&prepared);
        let mask = series_mask(&prepared, &palette);
        let panels = detect_panels(&prepared, &mask)?;
        let geometry = read_candles(&prepared, &mask, &panels, &palette)?;
        Some((prepared, geometry))
    }

    #[test]
    fn candles_are_recovered_from_rendered_charts() {
        let mut rng = Rng::new(900);
        let mut read = 0;
        let mut attempts = 0;
        for _ in 0..25 {
            let chart = render_chart(&mut rng, 0);
            attempts += 1;
            if let Some((_, geometry)) = geometry_for(&chart) {
                // Allow a small miscount at the panel edges; the count must
                // still be in the right neighbourhood or the split is wrong.
                let expected = chart.bars.len() as f32;
                let found = geometry.bars.len() as f32;
                if (found - expected).abs() / expected < 0.12 {
                    read += 1;
                }
            }
        }
        assert!(read * 2 >= attempts, "recovered candle counts on only {read}/{attempts} charts");
    }

    #[test]
    fn extracted_prices_track_the_ground_truth() {
        // The accuracy claim, stated as a distribution rather than a single
        // worst case.
        //
        // A per-chart worst-case assertion is the wrong shape for this: pixel
        // measurement always has a tail (an edge candle, a wick that lands one
        // slice over), and a threshold loose enough to absorb the tail stops
        // detecting the systematic errors that actually matter — a mis-detected
        // panel, an inverted axis, a volume histogram read as prices. Those
        // move the median and the 99th percentile, which is what is checked.
        //
        // Errors are expressed as a fraction of the visible price range, so
        // they are comparable across charts with different price levels.
        let mut rng = Rng::new(901);
        let mut errors: Vec<f64> = Vec::new();
        let mut charts_compared = 0;
        for _ in 0..30 {
            let chart = render_chart(&mut rng, 0);
            let Some((_, geometry)) = geometry_for(&chart) else { continue };
            if geometry.bars.len() != chart.bars.len() {
                continue;
            }
            charts_compared += 1;
            let span = chart.price_top - chart.price_bottom;
            let rows = (chart.plot.height().saturating_sub(1)) as f64;
            let to_price = |y: f32| chart.price_top - (f64::from(y) - chart.plot.top as f64) / rows * span;
            for (bar, truth) in geometry.bars.iter().zip(&chart.bars) {
                for (measured, actual) in [
                    (to_price(bar.high_y), truth.high),
                    (to_price(bar.low_y), truth.low),
                    (to_price(bar.close_y()), truth.close),
                ] {
                    errors.push((measured - actual).abs() / span);
                }
            }
        }
        assert!(charts_compared >= 8, "only {charts_compared} charts were comparable");
        assert!(errors.len() > 1_000, "only {} price comparisons", errors.len());
        errors.sort_by(f64::total_cmp);
        let quantile = |q: f64| errors[((errors.len() - 1) as f64 * q) as usize];
        let (median, p99, worst) = (quantile(0.5), quantile(0.99), errors[errors.len() - 1]);
        assert!(median < 0.010, "median error {median:.4} of the panel range");
        assert!(p99 < 0.050, "99th-percentile error {p99:.4} of the panel range");
        // No reading may land outside the panel it was measured in — that is
        // the signature of a structural failure, not of pixel noise.
        assert!(worst < 0.150, "worst error {worst:.4} of the panel range");
    }

    #[test]
    fn direction_is_read_from_candle_colour() {
        let mut rng = Rng::new(902);
        let mut agree = 0usize;
        let mut total = 0usize;
        for _ in 0..15 {
            let chart = render_chart(&mut rng, 0);
            let Some((_, geometry)) = geometry_for(&chart) else { continue };
            if geometry.bars.len() != chart.bars.len() {
                continue;
            }
            for (bar, truth) in geometry.bars.iter().zip(&chart.bars) {
                total += 1;
                if bar.bullish == Some(truth.close >= truth.open) {
                    agree += 1;
                }
            }
        }
        assert!(total > 200, "not enough comparable bars ({total})");
        // Dojis are genuinely ambiguous by colour, so this is not 100%.
        assert!(agree * 100 >= total * 90, "direction agreed on {agree}/{total}");
    }

    #[test]
    fn volume_panel_is_found_and_ordered_like_the_truth() {
        let mut rng = Rng::new(903);
        for _ in 0..40 {
            let chart = render_chart(&mut rng, 0);
            if !chart.has_volume_panel {
                continue;
            }
            let Some((_, geometry)) = geometry_for(&chart) else { continue };
            if geometry.panels.volume.is_none() || geometry.bars.len() != chart.bars.len() {
                continue;
            }
            let heights: Vec<f32> = geometry.bars.iter().filter_map(|bar| bar.volume_px).collect();
            if heights.len() < geometry.bars.len() / 2 {
                continue;
            }
            // The tallest volume bar should sit at the truth's peak volume.
            let found_peak = geometry
                .bars
                .iter()
                .enumerate()
                .filter_map(|(index, bar)| bar.volume_px.map(|height| (index, height)))
                .max_by(|left, right| left.1.total_cmp(&right.1))
                .map(|(index, _)| index);
            let truth_peak = chart
                .bars
                .iter()
                .enumerate()
                .max_by(|left, right| left.1.volume.total_cmp(&right.1.volume))
                .map(|(index, _)| index);
            if let (Some(found), Some(truth)) = (found_peak, truth_peak) {
                assert!(
                    found.abs_diff(truth) <= 2,
                    "volume peak at bar {found}, truth {truth}"
                );
                return;
            }
        }
    }

    #[test]
    fn palette_separates_bullish_from_bearish() {
        let mut rng = Rng::new(904);
        let chart = render_chart(&mut rng, 0);
        let prepared = prepare(DynamicImage::ImageRgb8(chart.image)).expect("prepare");
        let palette = detect_palette(&prepared);
        assert!(!palette.monochrome);
        let bullish = palette.bullish.expect("bullish colour");
        let bearish = palette.bearish.expect("bearish colour");
        assert!(
            bullish[1] as i32 - bullish[0] as i32 >= bearish[1] as i32 - bearish[0] as i32,
            "bullish colour should be the greener one"
        );
    }

    #[test]
    fn a_non_chart_yields_no_usable_geometry() {
        let mut rng = Rng::new(905);
        let mut readable = 0;
        for _ in 0..12 {
            let chart = render_chart(&mut rng, 3);
            if geometry_for(&chart).is_some() {
                readable += 1;
            }
        }
        // Geometry alone cannot always refuse a textured photo — that is the
        // chart-type head's job — but it must not read most of them as charts.
        assert!(readable <= 4, "{readable}/12 non-charts produced geometry");
    }

    #[test]
    fn line_charts_bucket_into_bars() {
        let mut rng = Rng::new(906);
        for _ in 0..10 {
            let chart = render_chart(&mut rng, 1);
            let prepared = prepare(DynamicImage::ImageRgb8(chart.image.clone())).expect("prepare");
            let palette = detect_palette(&prepared);
            let mask = series_mask(&prepared, &palette);
            let Some(panels) = detect_panels(&prepared, &mask) else { continue };
            let Some(geometry) = read_line_series(&prepared, &mask, &panels, 60) else { continue };
            assert!(geometry.bars.len() >= MIN_BARS_DETECTED);
            for bar in &geometry.bars {
                assert!(bar.high_y <= bar.low_y, "high must sit above low in pixels");
            }
            return;
        }
        panic!("no line chart produced a series");
    }

    #[test]
    fn ink_runs_finds_separated_marks() {
        let profile = vec![0, 3, 4, 0, 0, 5, 6, 7, 0, 2];
        assert_eq!(ink_runs(&profile), vec![(1, 3), (5, 8), (9, 10)]);
    }

    #[test]
    fn pitch_estimation_recovers_a_known_spacing() {
        let profile: Vec<f32> = (0..400).map(|i| if i % 9 < 4 { 8.0 } else { 0.0 }).collect();
        let pitch = estimate_pitch(&profile).expect("pitch");
        assert!((pitch - 9.0).abs() < 1.5, "estimated pitch {pitch}");
    }

    #[test]
    fn pitch_estimation_refuses_a_flat_profile() {
        assert!(estimate_pitch(&vec![5.0; 400]).is_none());
        assert!(estimate_pitch(&[1.0, 2.0]).is_none());
    }

    #[test]
    fn median_handles_empty_and_odd_inputs() {
        assert_eq!(median(&[]), None);
        assert_eq!(median(&[3.0, 1.0, 2.0]), Some(2.0));
    }
}
