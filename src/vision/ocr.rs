//! Reading the price axis: glyph segmentation, recognition, and number parsing.
//!
//! This is the step that turns geometry into money. Everything before it can
//! only say "this candle's high is 61 pixels above that one's low"; the axis
//! labels are what make that a price.
//!
//! Segmentation is deterministic connected-component analysis and recognition
//! is the trained glyph head — and crucially, **the trainer runs this exact
//! segmenter** over rendered text, so the model is fit on the same feature
//! distribution it will see in production rather than on clean font bitmaps
//! that never survive a camera.
//!
//! Nothing here is trusted on its own. `calibrate` re-derives the pixel→price
//! mapping from the recognised ticks and rejects it unless the ticks come out
//! monotone and the residuals are small, so a misread digit degrades to "we
//! could not read the axis" rather than to a confidently wrong price.

use super::font;
use super::image_ops::{Prepared, Rect};
use super::model::{GLYPH_FEATURE_COUNT, GLYPH_NORM_HEIGHT, GLYPH_NORM_WIDTH, VisionModel};

/// Smallest mark worth keeping. Two pixels is a genuine period at small type
/// sizes; one pixel is a compression artifact.
const MIN_GLYPH_INK: usize = 2;
/// Absolute ceiling on glyph height in pixels. Axis type does not get this big
/// even on a high-DPI screenshot, so anything taller is chart furniture.
const MAX_GLYPH_PIXELS: usize = 90;
/// A mark taller than this multiple of the region's median mark height is a
/// gridline or a border, not a character.
const MAX_HEIGHT_VS_MEDIAN: f32 = 2.5;
/// Likewise for width. This is what removes horizontal rules while keeping the
/// minus sign, which is as wide as a digit but no wider.
const MAX_WIDTH_VS_MEDIAN: f32 = 3.0;
/// Hard cap on components examined in one region, so a noisy crop cannot turn
/// into an unbounded amount of work.
const MAX_COMPONENTS: usize = 4_000;

/// One connected mark: its bounding box and the ink mask inside it.
#[derive(Debug, Clone)]
pub struct GlyphBox {
    pub rect: Rect,
    /// Row-major, `rect.width() * rect.height()`.
    pub mask: Vec<bool>,
}

impl GlyphBox {
    fn ink_count(&self) -> usize {
        self.mask.iter().filter(|set| **set).count()
    }
}

/// A horizontal run of glyphs that sit on the same baseline.
#[derive(Debug, Clone)]
pub struct TextLine {
    pub glyphs: Vec<GlyphBox>,
    pub top: usize,
    pub bottom: usize,
}

impl TextLine {
    /// Vertical centre in the coordinate space the line was segmented in. This
    /// is the y a recognised price is pinned to.
    pub fn centre_y(&self) -> f32 {
        (self.top + self.bottom) as f32 / 2.0
    }
    pub fn height(&self) -> usize {
        self.bottom.saturating_sub(self.top).max(1)
    }
}

/// Find every text line inside `region`, in top-to-bottom order.
///
/// Coordinates in the result are absolute in `image`, not relative to `region`,
/// so a caller can relate a label back to a chart row without bookkeeping.
pub fn segment_text_lines(image: &Prepared, region: Rect) -> Vec<TextLine> {
    let region = region.clamped(image.width, image.height);
    if region.is_empty() {
        return Vec::new();
    }
    // Filter in two passes, because the only reliable notion of "too big" is
    // relative to the other marks in the same region.
    //
    // A fixed fraction of the region height cannot work: in a tall axis strip a
    // numeral is a small fraction of it, while in a tight crop around one label
    // the numeral *is* the region. And a fixed minimum size cannot work either
    // — it silently deletes '.' and '-', which turns "53.73" into "5373" and
    // every decimal price into an integer one. So: keep anything that is not
    // obviously noise, measure the region's own type size, then drop the marks
    // that are far larger than it.
    let mut glyphs: Vec<GlyphBox> = connected_components(image, region)
        .into_iter()
        .filter(|glyph| {
            glyph.ink_count() >= MIN_GLYPH_INK
                && glyph.rect.height() <= MAX_GLYPH_PIXELS
                && glyph.rect.width() * 2 <= region.width().max(2)
        })
        .collect();
    if glyphs.is_empty() {
        return Vec::new();
    }
    let median_height = median(&glyphs.iter().map(|g| g.rect.height()).collect::<Vec<_>>()) as f32;
    let median_width = median(&glyphs.iter().map(|g| g.rect.width()).collect::<Vec<_>>()) as f32;
    glyphs.retain(|glyph| {
        glyph.rect.height() as f32 <= (median_height * MAX_HEIGHT_VS_MEDIAN).max(4.0)
            && glyph.rect.width() as f32 <= (median_width * MAX_WIDTH_VS_MEDIAN).max(4.0)
    });
    if glyphs.is_empty() {
        return Vec::new();
    }
    // Merge vertically stacked parts into whole characters *before* grouping
    // into lines. A colon is two dots that do not overlap each other
    // vertically at all, so line grouping puts them on two different lines and
    // a later merge never gets the chance to see them as one character.
    merge_stacked_marks(&mut glyphs);
    glyphs.sort_by_key(|glyph| (glyph.rect.top, glyph.rect.left));

    // Group by vertical overlap. Charting apps place one price per row, so a
    // line here is a label.
    let mut lines: Vec<TextLine> = Vec::new();
    for glyph in glyphs {
        let matching = lines.iter_mut().find(|line| {
            let overlap = glyph.rect.bottom.min(line.bottom).saturating_sub(glyph.rect.top.max(line.top));
            overlap * 2 >= glyph.rect.height().min(line.height())
        });
        match matching {
            Some(line) => {
                line.top = line.top.min(glyph.rect.top);
                line.bottom = line.bottom.max(glyph.rect.bottom);
                line.glyphs.push(glyph);
            }
            None => lines.push(TextLine {
                top: glyph.rect.top,
                bottom: glyph.rect.bottom,
                glyphs: vec![glyph],
            }),
        }
    }

    for line in &mut lines {
        line.glyphs.sort_by_key(|glyph| glyph.rect.left);
    }
    lines.sort_by_key(|line| line.top);
    lines
}

/// Median of a small integer sample. Returns 0 for an empty slice, which the
/// callers guard against before use.
fn median(values: &[usize]) -> usize {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
}

/// Merge marks that occupy the same horizontal slot and sit close together
/// vertically — the two dots of ':' and the three pieces of '%' arrive as
/// separate components but are one character each.
///
/// The vertical-proximity test is what keeps this from stitching a digit to the
/// digit directly above it in the next label: characters in adjacent axis
/// labels are separated by line spacing, which is comfortably more than the
/// gap inside a colon.
fn merge_stacked_marks(glyphs: &mut Vec<GlyphBox>) {
    // Two passes is enough for the deepest character in the alphabet ('%',
    // three pieces); bounding it also keeps a pathological region from looping.
    for _ in 0..2 {
        glyphs.sort_by_key(|glyph| (glyph.rect.left, glyph.rect.top));
        let mut merged: Vec<GlyphBox> = Vec::with_capacity(glyphs.len());
        let mut consumed = vec![false; glyphs.len()];
        for index in 0..glyphs.len() {
            if consumed[index] {
                continue;
            }
            let mut current = glyphs[index].clone();
            // Sorted by `left`, so only the marks starting before this one ends
            // can overlap it horizontally.
            for other in index + 1..glyphs.len() {
                if consumed[other] || glyphs[other].rect.left >= current.rect.right {
                    continue;
                }
                if should_stack(&current, &glyphs[other]) {
                    current = union_boxes(&current, &glyphs[other]);
                    consumed[other] = true;
                }
            }
            merged.push(current);
        }
        if merged.len() == glyphs.len() {
            *glyphs = merged;
            return;
        }
        *glyphs = merged;
    }
}

fn should_stack(left: &GlyphBox, right: &GlyphBox) -> bool {
    let overlap = left
        .rect
        .right
        .min(right.rect.right)
        .saturating_sub(left.rect.left.max(right.rect.left));
    let narrower = left.rect.width().min(right.rect.width()).max(1);
    if overlap * 10 < narrower * 6 {
        return false;
    }
    let vertical_gap = if left.rect.bottom <= right.rect.top {
        right.rect.top - left.rect.bottom
    } else if right.rect.bottom <= left.rect.top {
        left.rect.top - right.rect.bottom
    } else {
        0
    };
    let taller = left.rect.height().max(right.rect.height());
    vertical_gap <= taller.max(2)
        && left.rect.bottom.max(right.rect.bottom) - left.rect.top.min(right.rect.top)
            <= MAX_GLYPH_PIXELS
}

fn union_boxes(left: &GlyphBox, right: &GlyphBox) -> GlyphBox {
    let rect = Rect::new(
        left.rect.left.min(right.rect.left),
        left.rect.top.min(right.rect.top),
        left.rect.right.max(right.rect.right),
        left.rect.bottom.max(right.rect.bottom),
    );
    let mut mask = vec![false; rect.width() * rect.height()];
    for source in [left, right] {
        for y in 0..source.rect.height() {
            for x in 0..source.rect.width() {
                if source.mask[y * source.rect.width() + x] {
                    let target_x = source.rect.left + x - rect.left;
                    let target_y = source.rect.top + y - rect.top;
                    mask[target_y * rect.width() + target_x] = true;
                }
            }
        }
    }
    GlyphBox { rect, mask }
}

/// 8-connected component labelling over the ink mask, iterative so a large
/// region cannot blow the stack.
fn connected_components(image: &Prepared, region: Rect) -> Vec<GlyphBox> {
    let width = region.width();
    let height = region.height();
    let mut visited = vec![false; width * height];
    let mut components = Vec::new();
    let mut stack: Vec<(usize, usize)> = Vec::new();

    for start_y in 0..height {
        for start_x in 0..width {
            let index = start_y * width + start_x;
            if visited[index] || !image.is_ink(region.left + start_x, region.top + start_y) {
                continue;
            }
            if components.len() >= MAX_COMPONENTS {
                return components;
            }
            visited[index] = true;
            stack.clear();
            stack.push((start_x, start_y));
            let mut pixels = Vec::new();
            let (mut min_x, mut max_x, mut min_y, mut max_y) = (start_x, start_x, start_y, start_y);
            while let Some((x, y)) = stack.pop() {
                pixels.push((x, y));
                min_x = min_x.min(x);
                max_x = max_x.max(x);
                min_y = min_y.min(y);
                max_y = max_y.max(y);
                for dy in -1i64..=1 {
                    for dx in -1i64..=1 {
                        let nx = x as i64 + dx;
                        let ny = y as i64 + dy;
                        if nx < 0 || ny < 0 || nx >= width as i64 || ny >= height as i64 {
                            continue;
                        }
                        let (nx, ny) = (nx as usize, ny as usize);
                        let neighbour = ny * width + nx;
                        if !visited[neighbour] && image.is_ink(region.left + nx, region.top + ny) {
                            visited[neighbour] = true;
                            stack.push((nx, ny));
                        }
                    }
                }
            }
            let rect = Rect::new(
                region.left + min_x,
                region.top + min_y,
                region.left + max_x + 1,
                region.top + max_y + 1,
            );
            let mut mask = vec![false; rect.width() * rect.height()];
            for (x, y) in pixels {
                mask[(y - min_y) * rect.width() + (x - min_x)] = true;
            }
            components.push(GlyphBox { rect, mask });
        }
    }
    components
}

/// Feature vector for the glyph head.
///
/// The bitmap is stretched to a fixed box, which on its own would make '.'
/// identical to a filled '0'. The four appended features restore what the
/// stretch destroys: how wide the mark is relative to its height, how much of
/// its box is inked, and where it sits inside the text line.
pub fn glyph_features(glyph: &GlyphBox, line_top: usize, line_height: usize) -> Vec<f32> {
    let mut features = Vec::with_capacity(GLYPH_FEATURE_COUNT);
    let width = glyph.rect.width().max(1);
    let height = glyph.rect.height().max(1);

    for row in 0..GLYPH_NORM_HEIGHT {
        for column in 0..GLYPH_NORM_WIDTH {
            // Area-average the source cell so thin strokes survive the resample
            // as grey rather than vanishing.
            let x0 = column * width / GLYPH_NORM_WIDTH;
            let x1 = ((column + 1) * width / GLYPH_NORM_WIDTH).max(x0 + 1).min(width);
            let y0 = row * height / GLYPH_NORM_HEIGHT;
            let y1 = ((row + 1) * height / GLYPH_NORM_HEIGHT).max(y0 + 1).min(height);
            let mut set = 0.0f32;
            let mut total = 0.0f32;
            for y in y0..y1 {
                for x in x0..x1 {
                    if glyph.mask[y * width + x] {
                        set += 1.0;
                    }
                    total += 1.0;
                }
            }
            features.push(if total > 0.0 { set / total } else { 0.0 });
        }
    }

    let line_height = line_height.max(1) as f32;
    features.push((width as f32 / height as f32 / 3.0).min(1.0));
    features.push(glyph.ink_count() as f32 / (width * height) as f32);
    features.push(((glyph.rect.top.saturating_sub(line_top)) as f32 / line_height).min(1.0));
    features.push((height as f32 / line_height).min(1.0));
    features
}

/// One recognised axis label.
#[derive(Debug, Clone)]
pub struct AxisLabel {
    /// The characters as read.
    pub text: String,
    /// The numeric value the text parses to, if it parses at all.
    pub value: Option<f64>,
    /// Vertical centre of the label, in image pixels.
    pub y: f32,
    /// Mean per-glyph probability. Not a calibration guarantee — just how sure
    /// the head was about the characters.
    pub confidence: f32,
}

/// Recognise every label in a region.
pub fn read_labels(model: &VisionModel, image: &Prepared, region: Rect) -> Vec<AxisLabel> {
    segment_text_lines(image, region)
        .into_iter()
        .filter_map(|line| read_line(model, &line))
        .collect()
}

/// Recognise one line. Returns `None` for a line with no readable glyphs.
pub fn read_line(model: &VisionModel, line: &TextLine) -> Option<AxisLabel> {
    if line.glyphs.is_empty() || line.glyphs.len() > 24 {
        return None;
    }
    let mut text = String::new();
    let mut total_confidence = 0.0f32;
    for glyph in &line.glyphs {
        let features = glyph_features(glyph, line.top, line.height());
        let (character, confidence) = model.read_glyph(&features)?;
        text.push(character);
        total_confidence += confidence;
    }
    let confidence = total_confidence / line.glyphs.len() as f32;
    Some(AxisLabel {
        value: parse_number(&text),
        text,
        y: line.centre_y(),
        confidence,
    })
}

/// Parse a chart axis label into a number.
///
/// Handles both separator conventions (`1,234.56` and `1.234,56`), the K/M/B
/// abbreviations, and a trailing percent sign. Returns `None` rather than a
/// best guess when the text is not a number — a wrong tick is worse than a
/// missing one, because `calibrate` can work around a missing tick.
pub fn parse_number(text: &str) -> Option<f64> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let negative = trimmed.starts_with('-');
    let body = trimmed.trim_start_matches('-').trim_end_matches('%');
    let (body, multiplier) = match body.chars().last() {
        Some('K') => (&body[..body.len() - 1], 1_000.0),
        Some('M') => (&body[..body.len() - 1], 1_000_000.0),
        Some('B') => (&body[..body.len() - 1], 1_000_000_000.0),
        _ => (body, 1.0),
    };
    if body.is_empty() || !body.chars().all(|c| c.is_ascii_digit() || c == '.' || c == ',') {
        return None;
    }

    let dots = body.matches('.').count();
    let commas = body.matches(',').count();
    // The decimal separator is whichever of the two appears last and only once;
    // any separator that repeats is grouping.
    let decimal = match (dots, commas) {
        (0, 0) => None,
        (_, 0) if dots == 1 && is_decimal_group(body, '.') => Some('.'),
        (0, _) if commas == 1 && is_decimal_group(body, ',') => Some(','),
        (0, _) | (_, 0) => None,
        _ => body
            .rfind(['.', ','])
            .and_then(|index| body[index..].chars().next()),
    };

    let cleaned: String = body
        .chars()
        .filter_map(|character| match character {
            '.' | ',' if Some(character) == decimal => Some('.'),
            '.' | ',' => None,
            other => Some(other),
        })
        .collect();
    let value: f64 = cleaned.parse().ok()?;
    let value = value * multiplier;
    value.is_finite().then_some(if negative { -value } else { value })
}

/// A single separator is a decimal point unless it splits the string into a
/// clean thousands group (`64,250` / `64.250`), which is ambiguous by
/// construction. We resolve that ambiguity toward grouping, because axis labels
/// with three trailing zeros far more often mean thousands than milli-units.
fn is_decimal_group(body: &str, separator: char) -> bool {
    match body.split_once(separator) {
        Some((head, tail)) => {
            !(tail.len() == 3 && !head.is_empty() && head.len() <= 3 && tail.chars().all(|c| c.is_ascii_digit()))
        }
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vision::image_ops::{prepare, prepare_any_size};
    use crate::vision::render::{draw_text, render_text_sample};
    use crate::vision::rng::Rng;
    use image::{DynamicImage, Rgb, RgbImage};

    fn text_image(text: &str, scale: usize) -> Prepared {
        let mut image = RgbImage::from_pixel(400, 160, Rgb([15, 20, 30]));
        draw_text(&mut image, 20, 60, text, scale, [235, 240, 245]);
        prepare(DynamicImage::ImageRgb8(image)).expect("prepare")
    }

    #[test]
    fn segmentation_finds_one_glyph_per_character() {
        let image = text_image("64250.00", 3);
        let lines = segment_text_lines(&image, Rect::new(0, 0, image.width, image.height));
        assert_eq!(lines.len(), 1, "expected a single text line");
        assert_eq!(lines[0].glyphs.len(), 8, "one component per character");
    }

    #[test]
    fn segmentation_separates_stacked_lines() {
        let mut image = RgbImage::from_pixel(400, 200, Rgb([250, 250, 250]));
        draw_text(&mut image, 20, 20, "123", 2, [20, 20, 20]);
        draw_text(&mut image, 20, 120, "456", 2, [20, 20, 20]);
        let prepared = prepare(DynamicImage::ImageRgb8(image)).expect("prepare");
        let lines = segment_text_lines(&prepared, Rect::new(0, 0, 400, 200));
        assert_eq!(lines.len(), 2);
        assert!(lines[0].top < lines[1].top, "lines are ordered top-down");
    }

    #[test]
    fn colon_is_merged_into_one_glyph() {
        // The two dots of ':' are separate components that must not be read as
        // two characters.
        let image = text_image("09:30", 3);
        let lines = segment_text_lines(&image, Rect::new(0, 0, image.width, image.height));
        assert_eq!(lines[0].glyphs.len(), 5);
    }

    #[test]
    fn wide_rules_are_not_mistaken_for_glyphs() {
        let mut image = RgbImage::from_pixel(400, 160, Rgb([15, 20, 30]));
        for x in 5..395u32 {
            image.put_pixel(x, 80, Rgb([90, 100, 120]));
        }
        let prepared = prepare(DynamicImage::ImageRgb8(image)).expect("prepare");
        assert!(segment_text_lines(&prepared, Rect::new(0, 0, 400, 160)).is_empty());
    }

    #[test]
    fn glyph_features_have_the_declared_width_and_range() {
        let image = text_image("7", 4);
        let lines = segment_text_lines(&image, Rect::new(0, 0, image.width, image.height));
        let line = &lines[0];
        let features = glyph_features(&line.glyphs[0], line.top, line.height());
        assert_eq!(features.len(), GLYPH_FEATURE_COUNT);
        assert!(features.iter().all(|value| value.is_finite() && (0.0..=1.0).contains(value)));
    }

    #[test]
    fn period_and_zero_differ_in_the_extra_features() {
        // If these collide the glyph head can never separate them, and every
        // decimal price becomes an integer one.
        let image = text_image("0.", 4);
        let lines = segment_text_lines(&image, Rect::new(0, 0, image.width, image.height));
        let line = &lines[0];
        assert_eq!(line.glyphs.len(), 2);
        let zero = glyph_features(&line.glyphs[0], line.top, line.height());
        let period = glyph_features(&line.glyphs[1], line.top, line.height());
        let extras = GLYPH_NORM_WIDTH * GLYPH_NORM_HEIGHT;
        assert!(
            zero[extras..]
                .iter()
                .zip(&period[extras..])
                .any(|(a, b)| (a - b).abs() > 0.15),
            "'0' and '.' must be separable on the extra features"
        );
    }

    #[test]
    fn rendered_samples_segment_into_the_expected_glyph_count() {
        // The trainer relies on this: it only keeps a sample when segmentation
        // recovers exactly the characters it drew.
        let mut rng = Rng::new(55);
        let mut matched = 0;
        for _ in 0..60 {
            let text = "12345";
            let (image, _) = render_text_sample(&mut rng, text);
            let prepared = prepare_any_size(DynamicImage::ImageRgb8(image)).ok();
            let Some(prepared) = prepared else { continue };
            let lines = segment_text_lines(&prepared, Rect::new(0, 0, prepared.width, prepared.height));
            if lines.len() == 1 && lines[0].glyphs.len() == text.len() {
                matched += 1;
            }
        }
        assert!(matched > 20, "only {matched}/60 samples segmented cleanly");
    }

    #[test]
    fn parses_plain_and_grouped_numbers() {
        assert_eq!(parse_number("64250.00"), Some(64_250.0));
        assert_eq!(parse_number("64,250.00"), Some(64_250.0));
        assert_eq!(parse_number("64.250,00"), Some(64_250.0));
        assert_eq!(parse_number("1,234,567.25"), Some(1_234_567.25));
        assert_eq!(parse_number("0.00012"), Some(0.00012));
    }

    #[test]
    fn parses_abbreviations_and_signs() {
        assert_eq!(parse_number("64.25K"), Some(64_250.0));
        assert_eq!(parse_number("2.40M"), Some(2_400_000.0));
        assert_eq!(parse_number("1.50B"), Some(1_500_000_000.0));
        assert_eq!(parse_number("-12.50%"), Some(-12.5));
    }

    #[test]
    fn ambiguous_single_separator_resolves_to_grouping() {
        // "64,250" is sixty-four thousand on every exchange axis.
        assert_eq!(parse_number("64,250"), Some(64_250.0));
        assert_eq!(parse_number("64.250"), Some(64_250.0));
        // Two decimals is unambiguous.
        assert_eq!(parse_number("64.25"), Some(64.25));
    }

    #[test]
    fn rejects_things_that_are_not_numbers() {
        assert_eq!(parse_number(""), None);
        assert_eq!(parse_number("--"), None);
        assert_eq!(parse_number("K"), None);
        assert_eq!(parse_number("09:30"), None);
        assert_eq!(parse_number("12:34"), None);
    }
}
