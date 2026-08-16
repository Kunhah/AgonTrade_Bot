//! Synthetic chart renderer — the training set, and the ground truth the
//! extractor is tested against.
//!
//! # Why synthetic, and what it costs
//!
//! The alternative is training on user uploads, which we will not do: photos of
//! someone's positions are the most sensitive thing this product touches, and
//! "we keep your screenshots to improve the model" is the exact bargain the
//! rest of the platform refuses to make. So the corpus is generated: randomised
//! themes, candle counts, body widths, hollow/filled styles, gridlines, volume
//! panels, axis fonts, legends, watermarks, blur, and sensor noise.
//!
//! Be honest about the limit. A model fit on renders of *this* renderer sees a
//! narrower world than TradingView, Binance, Bybit and a phone camera pointed at
//! a monitor. That is why the chart-type head is only ever used to route or
//! refuse, why every extraction ships a quality score, and why the calibration
//! step independently verifies the axis fit instead of trusting the OCR.
//!
//! The other half of this file's job is `ground truth`: every render returns the
//! exact bars and price range it drew, so `extract` can be tested for
//! *numerical* accuracy rather than "it produced some bars".

use image::{Rgb, RgbImage};

use super::font::{GLYPH_HEIGHT, GLYPH_WIDTH, glyph};
use super::image_ops::Rect;
use super::rng::Rng;

/// A bar as the renderer drew it. The extractor's output is compared against
/// this in tests.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TruthBar {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

/// One rendered chart plus everything needed to grade a reading of it.
#[derive(Debug, Clone)]
pub struct SyntheticChart {
    pub image: RgbImage,
    pub bars: Vec<TruthBar>,
    /// Price-panel rectangle actually drawn into.
    pub plot: Rect,
    /// Price at `plot.top` and at the last row of the panel.
    pub price_top: f64,
    pub price_bottom: f64,
    /// Index into `model::CHART_CLASSES`.
    pub class: usize,
    pub has_volume_panel: bool,
}

/// Colour scheme for one render.
#[derive(Debug, Clone, Copy)]
struct Theme {
    background: [u8; 3],
    grid: [u8; 3],
    text: [u8; 3],
    bullish: [u8; 3],
    bearish: [u8; 3],
    line: [u8; 3],
    hollow_bullish: bool,
}

const DARK_BACKGROUNDS: [[u8; 3]; 5] = [
    [19, 23, 34],
    [13, 17, 23],
    [22, 26, 30],
    [7, 17, 31],
    [30, 34, 45],
];
const LIGHT_BACKGROUNDS: [[u8; 3]; 4] = [
    [255, 255, 255],
    [250, 250, 252],
    [244, 246, 248],
    [237, 240, 245],
];
const BULLISH_COLOURS: [[u8; 3]; 5] = [
    [38, 166, 154],
    [34, 171, 148],
    [14, 203, 129],
    [76, 175, 80],
    [0, 191, 165],
];
const BEARISH_COLOURS: [[u8; 3]; 5] = [
    [239, 83, 80],
    [242, 54, 69],
    [246, 70, 93],
    [244, 67, 54],
    [229, 57, 53],
];

fn pick_theme(rng: &mut Rng) -> Theme {
    let dark = rng.chance(0.65);
    let background = if dark {
        DARK_BACKGROUNDS[rng.range_usize(0, DARK_BACKGROUNDS.len() - 1)]
    } else {
        LIGHT_BACKGROUNDS[rng.range_usize(0, LIGHT_BACKGROUNDS.len() - 1)]
    };
    let shift = |base: [u8; 3], amount: i32| -> [u8; 3] {
        [
            (base[0] as i32 + amount).clamp(0, 255) as u8,
            (base[1] as i32 + amount).clamp(0, 255) as u8,
            (base[2] as i32 + amount).clamp(0, 255) as u8,
        ]
    };
    let bullish = BULLISH_COLOURS[rng.range_usize(0, BULLISH_COLOURS.len() - 1)];
    Theme {
        background,
        grid: shift(background, if dark { 26 } else { -26 }),
        text: shift(background, if dark { 130 } else { -130 }),
        bullish,
        bearish: BEARISH_COLOURS[rng.range_usize(0, BEARISH_COLOURS.len() - 1)],
        line: if rng.chance(0.5) { bullish } else { shift(background, if dark { 170 } else { -170 }) },
        hollow_bullish: rng.chance(0.3),
    }
}

/// Random-walk price path with occasional trend and volatility regimes, so the
/// corpus contains ranges, breakouts and reversals rather than one texture.
fn price_path(rng: &mut Rng, count: usize) -> Vec<TruthBar> {
    let mut price = rng.range_f32(20.0, 68_000.0) as f64;
    let mut volatility = rng.range_f32(0.004, 0.030) as f64;
    let mut drift = rng.range_f32(-0.004, 0.004) as f64;
    let mut bars = Vec::with_capacity(count);
    for index in 0..count {
        // Regime switches keep the shape distribution wide.
        if index > 0 && rng.chance(0.04) {
            drift = rng.range_f32(-0.006, 0.006) as f64;
            volatility = rng.range_f32(0.003, 0.035) as f64;
        }
        let open = price;
        let step = (drift + volatility * rng.normal() as f64) * open;
        let close = (open + step).max(open * 0.5);
        let wick = volatility * open * rng.range_f32(0.2, 1.6) as f64;
        let high = open.max(close) + wick * rng.range_f32(0.1, 1.0) as f64;
        let low = (open.min(close) - wick * rng.range_f32(0.1, 1.0) as f64).max(close * 0.5);
        let volume = (rng.range_f32(0.4, 1.0) as f64
            + if rng.chance(0.12) { rng.range_f32(1.0, 3.0) as f64 } else { 0.0 })
            * 1_000.0;
        bars.push(TruthBar { open, high, low, close, volume });
        price = close;
    }
    bars
}

/// Layout shared by every chart class.
struct Layout {
    width: usize,
    height: usize,
    plot: Rect,
    volume_panel: Option<Rect>,
    axis_on_right: bool,
    axis_width: usize,
    text_scale: usize,
}

fn pick_layout(rng: &mut Rng) -> Layout {
    let width = rng.range_usize(420, 900);
    let height = rng.range_usize(300, 640);
    let text_scale = rng.range_usize(1, 3);
    let axis_width = (GLYPH_WIDTH + 1) * text_scale * 9 + 6;
    let axis_on_right = rng.chance(0.75);
    let time_axis = (GLYPH_HEIGHT * text_scale) + 10;
    let volume_height = if rng.chance(0.45) { height / 5 } else { 0 };
    let top = rng.range_usize(6, 24);
    let plot_bottom = height.saturating_sub(time_axis + volume_height + 6);
    let (plot_left, plot_right) = if axis_on_right {
        (8, width.saturating_sub(axis_width))
    } else {
        (axis_width, width.saturating_sub(8))
    };
    let volume_panel = (volume_height > 0).then(|| {
        Rect::new(plot_left, plot_bottom + 4, plot_right, plot_bottom + 4 + volume_height)
    });
    Layout {
        width,
        height,
        plot: Rect::new(plot_left, top, plot_right, plot_bottom),
        volume_panel,
        axis_on_right,
        axis_width,
        text_scale,
    }
}

/// Render one chart of the requested class.
pub fn render_chart(rng: &mut Rng, class: usize) -> SyntheticChart {
    match class {
        0 => render_series(rng, 0),
        1 => render_series(rng, 1),
        2 => render_series(rng, 2),
        _ => render_non_chart(rng),
    }
}

/// Candlestick (`class == 0`), line (`1`) and OHLC-bar (`2`) charts share
/// layout, axis and decoration; only the mark differs.
fn render_series(rng: &mut Rng, class: usize) -> SyntheticChart {
    let layout = pick_layout(rng);
    let theme = pick_theme(rng);
    let mut image = RgbImage::from_pixel(layout.width as u32, layout.height as u32, Rgb(theme.background));

    // A line chart can carry many more points than a candlestick before the
    // marks merge, so the count depends on the mark.
    let count = if class == 1 {
        rng.range_usize(40, 220)
    } else {
        let pitch_room = layout.plot.width() / 4;
        rng.range_usize(30, pitch_room.clamp(30, 90))
    };
    let bars = price_path(rng, count);

    let (low, high) = bars.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), bar| {
        (lo.min(bar.low), hi.max(bar.high))
    });
    // Pad the range so extremes are not clipped to the panel edge — real
    // charting apps do the same, and an extreme sitting exactly on the border
    // is unreadable.
    let padding = (high - low).max(f64::MIN_POSITIVE) * rng.range_f32(0.03, 0.14) as f64;
    let price_top = high + padding;
    let price_bottom = low - padding;

    if rng.chance(0.8) {
        draw_grid(&mut image, &layout, theme);
    }
    draw_price_axis(&mut image, &layout, theme, price_top, price_bottom, rng);
    if rng.chance(0.7) {
        draw_time_axis(&mut image, &layout, theme, rng);
    }

    let to_y = |price: f64| -> f32 {
        let span = (price_top - price_bottom).max(f64::MIN_POSITIVE);
        let ratio = (price_top - price) / span;
        layout.plot.top as f32 + ratio as f32 * (layout.plot.height().saturating_sub(1)) as f32
    };
    let pitch = layout.plot.width() as f32 / count as f32;

    match class {
        0 => draw_candles(&mut image, &layout, theme, &bars, pitch, &to_y, rng),
        1 => draw_line(&mut image, &layout, theme, &bars, pitch, &to_y, rng),
        _ => draw_ohlc_bars(&mut image, &layout, theme, &bars, pitch, &to_y),
    }

    if let Some(panel) = layout.volume_panel {
        draw_volume(&mut image, panel, theme, &bars, pitch);
    }
    if rng.chance(0.45) {
        draw_legend(&mut image, &layout, theme, rng);
    }
    if rng.chance(0.2) {
        draw_watermark(&mut image, &layout, theme);
    }
    apply_capture_noise(&mut image, rng);

    SyntheticChart {
        image,
        bars,
        plot: layout.plot,
        price_top,
        price_bottom,
        class,
        has_volume_panel: layout.volume_panel.is_some(),
    }
}

fn draw_candles(
    image: &mut RgbImage,
    layout: &Layout,
    theme: Theme,
    bars: &[TruthBar],
    pitch: f32,
    to_y: &dyn Fn(f64) -> f32,
    rng: &mut Rng,
) {
    let body_ratio = rng.range_f32(0.5, 0.8);
    let body_width = ((pitch * body_ratio).round() as usize).max(1);
    let wick_width = if body_width >= 7 { 2 } else { 1 };
    for (index, bar) in bars.iter().enumerate() {
        let centre = layout.plot.left as f32 + (index as f32 + 0.5) * pitch;
        let bullish = bar.close >= bar.open;
        let colour = if bullish { theme.bullish } else { theme.bearish };
        let wick_left = (centre - wick_width as f32 / 2.0).round() as i64;
        fill_rect(
            image,
            wick_left,
            to_y(bar.high).round() as i64,
            wick_width,
            (to_y(bar.low) - to_y(bar.high)).round().max(1.0) as usize,
            colour,
        );
        let body_left = (centre - body_width as f32 / 2.0).round() as i64;
        let body_top = to_y(bar.open.max(bar.close)).round() as i64;
        let body_height = (to_y(bar.open.min(bar.close)) - to_y(bar.open.max(bar.close)))
            .round()
            .max(1.0) as usize;
        if bullish && theme.hollow_bullish && body_height > 3 && body_width > 2 {
            // Hollow bodies are the case a naive "fill between extremes" reader
            // gets wrong, so they have to be in the corpus.
            stroke_rect(image, body_left, body_top, body_width, body_height, colour);
        } else {
            fill_rect(image, body_left, body_top, body_width, body_height, colour);
        }
    }
}

fn draw_line(
    image: &mut RgbImage,
    layout: &Layout,
    theme: Theme,
    bars: &[TruthBar],
    pitch: f32,
    to_y: &dyn Fn(f64) -> f32,
    rng: &mut Rng,
) {
    let thickness = rng.range_usize(1, 3);
    let filled = rng.chance(0.4);
    let mut previous: Option<(f32, f32)> = None;
    for (index, bar) in bars.iter().enumerate() {
        let x = layout.plot.left as f32 + (index as f32 + 0.5) * pitch;
        let y = to_y(bar.close);
        if filled {
            let blend = blend_colour(theme.background, theme.line, 0.18);
            fill_rect(
                image,
                x.round() as i64,
                y.round() as i64,
                1,
                (layout.plot.bottom as f32 - y).max(0.0) as usize,
                blend,
            );
        }
        if let Some((px, py)) = previous {
            draw_thick_line(image, (px, py), (x, y), thickness, theme.line);
        }
        previous = Some((x, y));
    }
}

fn draw_ohlc_bars(
    image: &mut RgbImage,
    layout: &Layout,
    theme: Theme,
    bars: &[TruthBar],
    pitch: f32,
    to_y: &dyn Fn(f64) -> f32,
) {
    let tick = ((pitch * 0.35).round() as usize).max(1);
    for (index, bar) in bars.iter().enumerate() {
        let centre = layout.plot.left as f32 + (index as f32 + 0.5) * pitch;
        let colour = if bar.close >= bar.open { theme.bullish } else { theme.bearish };
        fill_rect(
            image,
            centre.round() as i64,
            to_y(bar.high).round() as i64,
            1,
            (to_y(bar.low) - to_y(bar.high)).round().max(1.0) as usize,
            colour,
        );
        fill_rect(image, centre.round() as i64 - tick as i64, to_y(bar.open).round() as i64, tick, 1, colour);
        fill_rect(image, centre.round() as i64, to_y(bar.close).round() as i64, tick, 1, colour);
    }
}

fn draw_volume(image: &mut RgbImage, panel: Rect, theme: Theme, bars: &[TruthBar], pitch: f32) {
    let peak = bars.iter().map(|bar| bar.volume).fold(0.0f64, f64::max).max(f64::MIN_POSITIVE);
    let body_width = ((pitch * 0.6).round() as usize).max(1);
    for (index, bar) in bars.iter().enumerate() {
        let centre = panel.left as f32 + (index as f32 + 0.5) * pitch;
        let height = ((bar.volume / peak) * (panel.height() as f64 - 1.0)).round().max(1.0) as usize;
        let colour = blend_colour(
            theme.background,
            if bar.close >= bar.open { theme.bullish } else { theme.bearish },
            0.55,
        );
        fill_rect(
            image,
            (centre - body_width as f32 / 2.0).round() as i64,
            (panel.bottom - height) as i64,
            body_width,
            height,
            colour,
        );
    }
}

fn draw_grid(image: &mut RgbImage, layout: &Layout, theme: Theme) {
    let rows = 5;
    for row in 0..=rows {
        let y = layout.plot.top + row * layout.plot.height() / rows.max(1);
        fill_rect(image, layout.plot.left as i64, y as i64, layout.plot.width(), 1, theme.grid);
    }
    let columns = 6;
    for column in 0..=columns {
        let x = layout.plot.left + column * layout.plot.width() / columns.max(1);
        fill_rect(image, x as i64, layout.plot.top as i64, 1, layout.plot.height(), theme.grid);
    }
}

/// Draw the price axis with "nice" round tick values, right-aligned in the axis
/// strip the way every charting app does it.
fn draw_price_axis(
    image: &mut RgbImage,
    layout: &Layout,
    theme: Theme,
    price_top: f64,
    price_bottom: f64,
    rng: &mut Rng,
) {
    let ticks = nice_ticks(price_bottom, price_top, rng.range_usize(4, 7));
    let span = (price_top - price_bottom).max(f64::MIN_POSITIVE);
    let glyph_advance = (GLYPH_WIDTH + 1) * layout.text_scale;
    for value in ticks {
        let ratio = (price_top - value) / span;
        let y = layout.plot.top as f32 + ratio as f32 * (layout.plot.height().saturating_sub(1)) as f32;
        let label = format_tick(value);
        let text_width = label.chars().count() * glyph_advance;
        let x = if layout.axis_on_right {
            layout.plot.right + 5
        } else {
            layout.axis_width.saturating_sub(text_width + 5)
        };
        draw_text(
            image,
            x as i64,
            (y - (GLYPH_HEIGHT * layout.text_scale) as f32 / 2.0).round() as i64,
            &label,
            layout.text_scale,
            theme.text,
        );
    }
}

fn draw_time_axis(image: &mut RgbImage, layout: &Layout, theme: Theme, rng: &mut Rng) {
    let y = layout.height.saturating_sub(GLYPH_HEIGHT * layout.text_scale + 3);
    let count = rng.range_usize(3, 6);
    for index in 0..count {
        let x = layout.plot.left + (index + 1) * layout.plot.width() / (count + 1);
        let label = format!("{:02}:{:02}", rng.range_usize(0, 23), rng.range_usize(0, 5) * 10);
        draw_text(image, x as i64, y as i64, &label, layout.text_scale, theme.text);
    }
}

fn draw_legend(image: &mut RgbImage, layout: &Layout, theme: Theme, rng: &mut Rng) {
    let label = format!(
        "{}:{}",
        rng.range_usize(1, 240),
        rng.range_usize(100, 999)
    );
    draw_text(image, layout.plot.left as i64 + 6, layout.plot.top as i64 + 4, &label, layout.text_scale, theme.text);
}

/// A faint diagonal wash, standing in for the broker watermarks that sit on top
/// of the data in a lot of real screenshots.
fn draw_watermark(image: &mut RgbImage, layout: &Layout, theme: Theme) {
    let colour = blend_colour(theme.background, theme.text, 0.10);
    for step in 0..layout.plot.width().min(layout.plot.height()) {
        let x = layout.plot.left + step;
        let y = layout.plot.top + step * layout.plot.height() / layout.plot.width().max(1);
        fill_rect(image, x as i64, y as i64, 3, 3, colour);
    }
}

/// Non-charts: gradients, blobs, and dense text pages. The head has to be able
/// to say "this is not a chart" or the extractor will invent bars from a photo
/// of a wall.
fn render_non_chart(rng: &mut Rng) -> SyntheticChart {
    let width = rng.range_usize(300, 800);
    let height = rng.range_usize(260, 700);
    let mut image = RgbImage::new(width as u32, height as u32);
    let base = [
        rng.range_usize(0, 255) as u8,
        rng.range_usize(0, 255) as u8,
        rng.range_usize(0, 255) as u8,
    ];
    let flavour = rng.range_usize(0, 2);
    for y in 0..height {
        for x in 0..width {
            let pixel = match flavour {
                // Smooth gradient with sensor noise — a photo of a surface.
                0 => {
                    let ramp = (x as f32 / width as f32 * 90.0 + y as f32 / height as f32 * 60.0) as i32;
                    [
                        (base[0] as i32 + ramp).clamp(0, 255) as u8,
                        (base[1] as i32 + ramp / 2).clamp(0, 255) as u8,
                        (base[2] as i32 - ramp / 3).clamp(0, 255) as u8,
                    ]
                }
                // Soft blobs — an out-of-focus scene.
                1 => {
                    let wave = ((x as f32 / 23.0).sin() * (y as f32 / 31.0).cos() * 70.0) as i32;
                    [
                        (base[0] as i32 + wave).clamp(0, 255) as u8,
                        (base[1] as i32 + wave).clamp(0, 255) as u8,
                        (base[2] as i32 + wave).clamp(0, 255) as u8,
                    ]
                }
                _ => base,
            };
            image.put_pixel(x as u32, y as u32, Rgb(pixel));
        }
    }
    if flavour == 2 {
        // A page of text. This is the hard negative: lots of ink, high column
        // variance, no periodic vertical marks.
        let text_colour = if super::image_ops::luminance(base) > 0.5 { [20, 20, 20] } else { [235, 235, 235] };
        let scale = rng.range_usize(1, 2);
        let mut y = 10;
        while y + GLYPH_HEIGHT * scale < height {
            let mut x = rng.range_usize(6, 20);
            while x + GLYPH_WIDTH * scale < width - 10 {
                let word: String = (0..rng.range_usize(2, 7))
                    .map(|_| char::from_digit(rng.range_usize(0, 9) as u32, 10).unwrap_or('0'))
                    .collect();
                draw_text(&mut image, x as i64, y as i64, &word, scale, text_colour);
                x += word.chars().count() * (GLYPH_WIDTH + 1) * scale + (GLYPH_WIDTH * scale);
            }
            y += GLYPH_HEIGHT * scale + rng.range_usize(3, 8);
        }
    }
    apply_capture_noise(&mut image, rng);
    SyntheticChart {
        image,
        bars: Vec::new(),
        plot: Rect::new(0, 0, width, height),
        price_top: 0.0,
        price_bottom: 0.0,
        class: 3,
        has_volume_panel: false,
    }
}

/// Blur and per-pixel noise, standing in for camera capture and JPEG recompression.
fn apply_capture_noise(image: &mut RgbImage, rng: &mut Rng) {
    if rng.chance(0.35) {
        box_blur(image);
    }
    let amplitude = rng.range_usize(0, 9) as i32;
    if amplitude == 0 {
        return;
    }
    for pixel in image.pixels_mut() {
        for channel in 0..3 {
            let jitter = rng.range_usize(0, (amplitude * 2) as usize) as i32 - amplitude;
            pixel[channel] = (pixel[channel] as i32 + jitter).clamp(0, 255) as u8;
        }
    }
}

fn box_blur(image: &mut RgbImage) {
    let (width, height) = (image.width(), image.height());
    let source = image.clone();
    for y in 1..height.saturating_sub(1) {
        for x in 1..width.saturating_sub(1) {
            let mut sums = [0u32; 3];
            for dy in 0..3u32 {
                for dx in 0..3u32 {
                    let pixel = source.get_pixel(x + dx - 1, y + dy - 1);
                    for channel in 0..3 {
                        sums[channel] += u32::from(pixel[channel]);
                    }
                }
            }
            image.put_pixel(
                x,
                y,
                Rgb([(sums[0] / 9) as u8, (sums[1] / 9) as u8, (sums[2] / 9) as u8]),
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Drawing primitives
// ---------------------------------------------------------------------------

fn fill_rect(image: &mut RgbImage, left: i64, top: i64, width: usize, height: usize, colour: [u8; 3]) {
    for y in top..top + height as i64 {
        for x in left..left + width as i64 {
            if x >= 0 && y >= 0 && (x as u32) < image.width() && (y as u32) < image.height() {
                image.put_pixel(x as u32, y as u32, Rgb(colour));
            }
        }
    }
}

fn stroke_rect(image: &mut RgbImage, left: i64, top: i64, width: usize, height: usize, colour: [u8; 3]) {
    fill_rect(image, left, top, width, 1, colour);
    fill_rect(image, left, top + height as i64 - 1, width, 1, colour);
    fill_rect(image, left, top, 1, height, colour);
    fill_rect(image, left + width as i64 - 1, top, 1, height, colour);
}

fn draw_thick_line(image: &mut RgbImage, from: (f32, f32), to: (f32, f32), thickness: usize, colour: [u8; 3]) {
    let steps = ((to.0 - from.0).abs().max((to.1 - from.1).abs()).ceil() as usize).max(1);
    for step in 0..=steps {
        let ratio = step as f32 / steps as f32;
        let x = from.0 + (to.0 - from.0) * ratio;
        let y = from.1 + (to.1 - from.1) * ratio;
        fill_rect(
            image,
            (x - thickness as f32 / 2.0).round() as i64,
            (y - thickness as f32 / 2.0).round() as i64,
            thickness,
            thickness,
            colour,
        );
    }
}

fn blend_colour(from: [u8; 3], to: [u8; 3], amount: f32) -> [u8; 3] {
    let amount = amount.clamp(0.0, 1.0);
    [
        (from[0] as f32 + (to[0] as f32 - from[0] as f32) * amount).round() as u8,
        (from[1] as f32 + (to[1] as f32 - from[1] as f32) * amount).round() as u8,
        (from[2] as f32 + (to[2] as f32 - from[2] as f32) * amount).round() as u8,
    ]
}

/// Draw a string with the built-in bitmap font at an integer scale.
pub fn draw_text(image: &mut RgbImage, x: i64, y: i64, text: &str, scale: usize, colour: [u8; 3]) {
    let mut cursor = x;
    for character in text.chars() {
        if let Some(bitmap) = glyph(character) {
            for (row, bits) in bitmap.iter().enumerate() {
                for column in 0..GLYPH_WIDTH {
                    if bits & (1 << (GLYPH_WIDTH - 1 - column)) != 0 {
                        fill_rect(
                            image,
                            cursor + (column * scale) as i64,
                            y + (row * scale) as i64,
                            scale,
                            scale,
                            colour,
                        );
                    }
                }
            }
        }
        cursor += ((GLYPH_WIDTH + 1) * scale) as i64;
    }
}

/// Tick values a human would pick: 1/2/5 x 10^n inside the range.
pub fn nice_ticks(low: f64, high: f64, target_count: usize) -> Vec<f64> {
    let span = high - low;
    if !span.is_finite() || span <= 0.0 || target_count == 0 {
        return Vec::new();
    }
    let rough = span / target_count as f64;
    let magnitude = 10f64.powf(rough.log10().floor());
    let normalised = rough / magnitude;
    let step = magnitude
        * if normalised <= 1.0 {
            1.0
        } else if normalised <= 2.0 {
            2.0
        } else if normalised <= 5.0 {
            5.0
        } else {
            10.0
        };
    let mut ticks = Vec::new();
    let first = (low / step).ceil() * step;
    let mut value = first;
    // Bound the loop independently of the arithmetic so a pathological
    // step can never spin here.
    while value <= high && ticks.len() < target_count + 3 {
        ticks.push(value);
        value += step;
    }
    ticks
}

/// Format a tick the way charting apps do, including the K/M abbreviations the
/// OCR head has to be able to read back.
pub fn format_tick(value: f64) -> String {
    let magnitude = value.abs();
    if magnitude >= 1_000_000.0 {
        format!("{:.2}M", value / 1_000_000.0)
    } else if magnitude >= 10_000.0 {
        format!("{:.2}K", value / 1_000.0)
    } else if magnitude >= 100.0 {
        format!("{value:.2}")
    } else if magnitude >= 1.0 {
        format!("{value:.3}")
    } else {
        format!("{value:.5}")
    }
}

/// Render one text line onto a fresh image, for glyph-head training. Returns
/// the image plus the string it drew.
pub fn render_text_sample(rng: &mut Rng, text: &str) -> (RgbImage, usize) {
    let scale = rng.range_usize(1, 4);
    let padding = rng.range_usize(3, 8);
    let width = text.chars().count() * (GLYPH_WIDTH + 1) * scale + padding * 2;
    let height = GLYPH_HEIGHT * scale + padding * 2;
    let dark = rng.chance(0.6);
    let background = if dark {
        DARK_BACKGROUNDS[rng.range_usize(0, DARK_BACKGROUNDS.len() - 1)]
    } else {
        LIGHT_BACKGROUNDS[rng.range_usize(0, LIGHT_BACKGROUNDS.len() - 1)]
    };
    let contrast = rng.range_f32(0.55, 1.0);
    let ink = blend_colour(background, if dark { [255, 255, 255] } else { [0, 0, 0] }, contrast);
    let mut image = RgbImage::from_pixel(width as u32, height as u32, Rgb(background));
    draw_text(&mut image, padding as i64, padding as i64, text, scale, ink);
    if rng.chance(0.3) {
        box_blur(&mut image);
    }
    let amplitude = rng.range_usize(0, 7) as i32;
    if amplitude > 0 {
        for pixel in image.pixels_mut() {
            for channel in 0..3 {
                let jitter = rng.range_usize(0, (amplitude * 2) as usize) as i32 - amplitude;
                pixel[channel] = (pixel[channel] as i32 + jitter).clamp(0, 255) as u8;
            }
        }
    }
    (image, scale)
}

/// A random axis-label-shaped string, drawn from the same grammar the price
/// axis uses so the glyph head trains on realistic character mixes.
pub fn random_axis_label(rng: &mut Rng) -> String {
    match rng.range_usize(0, 5) {
        0 => format!("{}.{:02}", rng.range_usize(100, 99_999), rng.range_usize(0, 99)),
        1 => format!("{},{:03}.{:02}", rng.range_usize(1, 99), rng.range_usize(0, 999), rng.range_usize(0, 99)),
        2 => format!("{}.{:02}K", rng.range_usize(1, 999), rng.range_usize(0, 99)),
        3 => format!("{}.{:02}M", rng.range_usize(1, 999), rng.range_usize(0, 99)),
        4 => format!("0.{:05}", rng.range_usize(0, 99_999)),
        _ => format!("-{}.{:02}%", rng.range_usize(0, 99), rng.range_usize(0, 99)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_class_renders_within_bounds() {
        let mut rng = Rng::new(101);
        for class in 0..4 {
            let chart = render_chart(&mut rng, class);
            assert_eq!(chart.class, class);
            assert!(chart.image.width() >= 300 && chart.image.height() >= 260);
            if class < 3 {
                assert!(!chart.bars.is_empty(), "class {class} drew no bars");
                assert!(chart.plot.right <= chart.image.width() as usize);
                assert!(chart.plot.bottom <= chart.image.height() as usize);
                assert!(chart.price_top > chart.price_bottom);
            }
        }
    }

    #[test]
    fn truth_bars_are_internally_consistent() {
        let mut rng = Rng::new(202);
        for _ in 0..20 {
            for bar in render_chart(&mut rng, 0).bars {
                assert!(bar.high >= bar.open.max(bar.close), "high below body");
                assert!(bar.low <= bar.open.min(bar.close), "low above body");
                assert!(bar.low > 0.0 && bar.volume > 0.0);
            }
        }
    }

    #[test]
    fn nice_ticks_land_on_round_numbers_inside_the_range() {
        let ticks = nice_ticks(97.3, 143.8, 5);
        assert!(!ticks.is_empty());
        for tick in &ticks {
            assert!(*tick >= 97.3 && *tick <= 143.8, "{tick} outside range");
        }
        // Successive ticks are evenly spaced.
        for pair in ticks.windows(2) {
            assert!((pair[1] - pair[0] - (ticks[1] - ticks[0])).abs() < 1e-9);
        }
    }

    #[test]
    fn nice_ticks_rejects_degenerate_ranges() {
        assert!(nice_ticks(10.0, 10.0, 5).is_empty());
        assert!(nice_ticks(10.0, 1.0, 5).is_empty());
        assert!(nice_ticks(f64::NAN, 1.0, 5).is_empty());
        assert!(nice_ticks(1.0, 10.0, 0).is_empty());
    }

    #[test]
    fn tick_formats_stay_inside_the_ocr_alphabet() {
        for value in [0.000_12_f64, 4.5, 250.0, 64_250.0, 2_400_000.0] {
            for character in format_tick(value).chars() {
                assert!(
                    super::super::font::class_of(character).is_some(),
                    "format_tick emitted {character}, which the glyph head cannot read"
                );
            }
        }
    }

    #[test]
    fn random_axis_labels_stay_inside_the_ocr_alphabet() {
        let mut rng = Rng::new(303);
        for _ in 0..200 {
            for character in random_axis_label(&mut rng).chars() {
                assert!(super::super::font::class_of(character).is_some(), "{character}");
            }
        }
    }

    #[test]
    fn text_samples_actually_contain_ink() {
        let mut rng = Rng::new(404);
        let (image, _) = render_text_sample(&mut rng, "12345");
        let colours: std::collections::HashSet<[u8; 3]> =
            image.pixels().map(|pixel| [pixel[0], pixel[1], pixel[2]]).collect();
        assert!(colours.len() > 1, "the sample is a solid block");
    }

    #[test]
    fn rendering_is_deterministic_for_a_seed() {
        let left = render_chart(&mut Rng::new(7), 0);
        let right = render_chart(&mut Rng::new(7), 0);
        assert_eq!(left.image.as_raw(), right.image.as_raw());
        assert_eq!(left.bars, right.bars);
    }
}
