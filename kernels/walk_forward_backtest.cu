// GPU walk-forward backtest kernel — production-faithful port.
//
// 1:1 mirror of src/walk_forward_kernel.rs::run_segment, which itself is
// bit-parity-verified against the production engine
// (src/research.rs::run_strategy_backtest_on_klines +
//  src/trading/strategies.rs::analyze + src/trading/indicators.rs).
// See src/bin/kernel_parity_check.rs for the parity proof.
//
// IMPORTANT — production behaviour faithfully replicated:
//   * 7 always-on indicators: EMA short/long, Bollinger, MACD (signal-line
//     EMA over signal_period), RSI (legacy full-buffer with period ignored, OR
//     opt-in Wilder RSI of length rsi_period when rsi_mode==1), VWAP
//     (cum_pv/cum_v over the bounded buffer), Ichimoku cloud, Donchian
//     breakout boost (tf-weighted, ADX-scaled).
//   * Per-indicator exponents from the BOT: ema/bb/macd/rsi/vwap/ichimoku.
//   * `max_history = ema_long_period.max(50)` bounds the RSI/VWAP/Ichimoku
//     window. With ema_long ≥ 50, RSI's gate `buffer_len ≥ ema_long+1` is
//     unsatisfiable → RSI is dead. We replicate that exactly.
//   * Ichimoku's `needed = senkou_b.max(kijun).max(tenkan) + kijun` must be
//     ≤ buffer_len; otherwise off.
//   * ADX is Wilder's smoothed ADX over the max_history-bounded window
//     (indicators.rs::calculate_adx / adx_wilder_f64; unified 2026-06-04 so
//     the signal path and regime classifier share one definition).
//   * Threshold gate is `|buy − sell| > (buy + sell) · threshold`.
//   * Position-aware pressure (when ≥ 2 lots, sensitivity NOT applied):
//       sell += (price / upper_half_avg)^selling_exp
//       buy  += (lower_half_avg / price)^buying_exp
//     where upper_half_avg is the avg of the CHEAPER half (production's
//     misleading naming) and lower_half_avg the PRICIER half.
//   * Exponent caps: selling_exp ≤ 5.0, buying_exp ≤ 2.5.
//   * FIFO price-sorted lots, sell pops cheapest first.
//   * Cost model: rate = (broker_fee_bps + slippage_bps) / 10000;
//     half_spread = (rate · 0.25).clamp(0, 0.10); fill = price · (1 ± hs);
//     proportional rate charged on SELL leg only (apply_to_notional).
//
// f64 precision throughout. nvcc's FMA contraction is left enabled — the
// CPU/GPU parity script accepts that drift on a few derived metrics.

#include <cuda_runtime.h>
#include <math_constants.h>

// ── Mirrors Rust SampledConfig (#[repr(C)]). Field order MUST match. ──────
struct SampledConfig {
    unsigned int strategy_mode;     // 0 mean_rev, 1 trend_follow, 2 adaptive
    double threshold;
    double sensitivity_buy;
    double sensitivity_sell;
    double ema_exponent;
    double bollinger_exponent;
    double macd_exponent;
    double rsi_exponent;
    double vwap_exponent;
    double ichimoku_exponent;
    double buying_exponent;
    double selling_exponent;
    double adx_filter_min;
    double adx_filter_max;
    double regime_adx_threshold;
    unsigned int ema_short_period;
    unsigned int ema_long_period;
    unsigned int signal_period;
    unsigned int bollinger_period;
    unsigned int tenkan_period;
    unsigned int kijun_period;
    unsigned int senkou_span_b_period;
    unsigned int donchian_period;
    unsigned int adx_period;
    double bollinger_stddev;        // configurable BB multiplier (was hardcoded 2.0)
    unsigned int rsi_period;        // RSI length for Wilder mode
    unsigned int rsi_mode;          // 0 = legacy full-buffer RSI, 1 = Wilder RSI
};

struct SegmentResult {
    double final_balance;
    double max_drawdown_pct;
    double return_pct;
    unsigned int total_trades;
    unsigned int winning_lots;
    unsigned int losing_lots;
};

// One pyramid lot: amount bought at `price` (the half-spread fill price).
struct Lot { double price; double amount; };

// ── Indicator helpers ─────────────────────────────────────────────────────

// Wilder's ADX over the window [win_start, end_idx] — EXACT mirror of
// indicators.rs::adx_wilder_f64 (shared by production calculate_adx and the
// Rust kernel) and regime::compute_adx_wilder.
// CHANGED 2026-06-04: was a noisy single-window DX (no smoothing); now Wilder
// smoothed. The window mirrors production's max_history-bounded buffer.
// Returns NaN if the window holds < 2*period+1 bars. DX values are appended
// chronologically, then the final ADX is the mean of the last `period` of them.
__device__ double compute_adx_wilder(
    const double* __restrict__ highs, const double* __restrict__ lows,
    const double* __restrict__ closes, int win_start, int end_idx, unsigned int period
) {
    if (period == 0 || end_idx < win_start) return CUDART_NAN;
    const int n = end_idx - win_start + 1;
    if (n < (int)period * 2 + 1) return CUDART_NAN;
    const double pf = (double)period;
    double tr_smooth = 0.0, plus_dm_smooth = 0.0, minus_dm_smooth = 0.0;
    // Ring buffer of the most-recent `cap` DX values. The final ADX is the
    // mean of the last min(total_dx, period) values (production take_n).
    const int cap = (period <= 64u) ? (int)period : 64;
    double dx_ring[64];           // adx_period is always 14; 64 is a safe cap.
    int dx_count = 0;             // total DX values produced
    int ring_head = 0;            // next write slot (overwrites oldest when full)
    for (int i = 1; i < n; ++i) {
        const double high_i = highs[win_start + i];
        const double low_i = lows[win_start + i];
        const double prev_high = highs[win_start + i - 1];
        const double prev_low = lows[win_start + i - 1];
        const double prev_close = closes[win_start + i - 1];
        const double tr = fmax(high_i - low_i, fmax(fabs(high_i - prev_close), fabs(low_i - prev_close)));
        const double up_move = high_i - prev_high;
        const double down_move = prev_low - low_i;
        const double plus_dm = (up_move > down_move && up_move > 0.0) ? up_move : 0.0;
        const double minus_dm = (down_move > up_move && down_move > 0.0) ? down_move : 0.0;
        if ((unsigned int)i <= period) {
            tr_smooth += tr;
            plus_dm_smooth += plus_dm;
            minus_dm_smooth += minus_dm;
        } else {
            tr_smooth = tr_smooth - (tr_smooth / pf) + tr;
            plus_dm_smooth = plus_dm_smooth - (plus_dm_smooth / pf) + plus_dm;
            minus_dm_smooth = minus_dm_smooth - (minus_dm_smooth / pf) + minus_dm;
            if (tr_smooth > 0.0) {
                const double plus_di = 100.0 * plus_dm_smooth / tr_smooth;
                const double minus_di = 100.0 * minus_dm_smooth / tr_smooth;
                const double di_sum = plus_di + minus_di;
                const double dx = (di_sum > 0.0) ? 100.0 * fabs(plus_di - minus_di) / di_sum : 0.0;
                dx_ring[ring_head] = dx;
                ring_head = (ring_head + 1) % cap;
                ++dx_count;
            }
        }
    }
    if (dx_count == 0) return CUDART_NAN;
    const int take_n = (dx_count < cap) ? dx_count : cap;
    double s = 0.0;
    for (int k = 0; k < take_n; ++k) s += dx_ring[k];
    return s / (double)take_n;
}

// RSI over a window [win_start, end_idx]: gains/losses over consecutive close
// changes, ignoring the period arg (production behaviour).
__device__ double compute_rsi_window(
    const double* __restrict__ closes, int win_start, int end_idx
) {
    if (end_idx <= win_start) return CUDART_NAN;
    double gains = 0.0, losses = 0.0;
    unsigned int n = 0;
    for (int i = win_start + 1; i <= end_idx; ++i) {
        const double ch = closes[i] - closes[i - 1];
        if (ch > 0.0) gains += ch; else losses += -ch;
        ++n;
    }
    if (n == 0) return CUDART_NAN;
    const double avg_gain = gains / (double)n;
    const double avg_loss = losses / (double)n;
    if (avg_loss == 0.0) return 100.0;
    const double rs = avg_gain / avg_loss;
    return 100.0 - 100.0 / (1.0 + rs);
}

// Wilder RSI of length `period` over [win_start, end_idx] — EXACT mirror of
// indicators.rs::rsi_wilder_f64 (shared by production calculate_rsi_wilder and
// the Rust kernel). Seeds the first `period` changes with a simple average,
// then applies Wilder's recurrence forward. NaN if the window < period+1 bars.
__device__ double compute_rsi_wilder(
    const double* __restrict__ closes, int win_start, int end_idx, unsigned int period
) {
    if (period == 0 || end_idx < win_start) return CUDART_NAN;
    const int n = end_idx - win_start + 1;
    if (n < (int)period + 1) return CUDART_NAN;
    const double pf = (double)period;
    double avg_gain = 0.0, avg_loss = 0.0;
    for (unsigned int i = 1; i <= period; ++i) {
        const double ch = closes[win_start + i] - closes[win_start + i - 1];
        if (ch > 0.0) avg_gain += ch; else avg_loss += -ch;
    }
    avg_gain /= pf;
    avg_loss /= pf;
    for (int i = (int)period + 1; i < n; ++i) {
        const double ch = closes[win_start + i] - closes[win_start + i - 1];
        const double g = (ch > 0.0) ? ch : 0.0;
        const double l = (ch > 0.0) ? 0.0 : -ch;
        avg_gain = (avg_gain * (pf - 1.0) + g) / pf;
        avg_loss = (avg_loss * (pf - 1.0) + l) / pf;
    }
    if (avg_loss == 0.0) return 100.0;
    const double rs = avg_gain / avg_loss;
    return 100.0 - 100.0 / (1.0 + rs);
}

// VWAP = Σ(close·vol)/Σ(vol) over [win_start, end_idx]. Production uses
// close·volume (not typical price).
__device__ double compute_vwap_window(
    const double* __restrict__ closes, const double* __restrict__ volumes,
    int win_start, int end_idx
) {
    double pv = 0.0, v = 0.0;
    for (int i = win_start; i <= end_idx; ++i) {
        pv += closes[i] * volumes[i];
        v += volumes[i];
    }
    if (v == 0.0) return CUDART_NAN;
    return pv / v;
}

__device__ void compute_bollinger(
    const double* __restrict__ closes, int end_idx, unsigned int period,
    double std_dev, double* out_upper, double* out_lower
) {
    if (period == 0 || end_idx + 1 < (int)period) {
        *out_upper = *out_lower = CUDART_NAN;
        return;
    }
    const int start = end_idx + 1 - (int)period;
    double sum = 0.0;
    for (int i = start; i <= end_idx; ++i) sum += closes[i];
    const double mean = sum / (double)period;
    double var = 0.0;
    for (int i = start; i <= end_idx; ++i) {
        const double d = closes[i] - mean;
        var += d * d;
    }
    const double sd = sqrt(var / (double)period);
    *out_upper = mean + sd * std_dev;
    *out_lower = mean - sd * std_dev;
}

__device__ double highest_high(const double* highs, int end_idx, unsigned int period, int offset) {
    const int len = end_idx + 1;
    if (len < (int)period + offset || period == 0) return CUDART_NAN;
    const int e = len - offset;
    const int s = e - (int)period;
    double m = -CUDART_INF;
    for (int i = s; i < e; ++i) if (highs[i] > m) m = highs[i];
    return m;
}
__device__ double lowest_low(const double* lows, int end_idx, unsigned int period, int offset) {
    const int len = end_idx + 1;
    if (len < (int)period + offset || period == 0) return CUDART_NAN;
    const int e = len - offset;
    const int s = e - (int)period;
    double m = CUDART_INF;
    for (int i = s; i < e; ++i) if (lows[i] < m) m = lows[i];
    return m;
}
__device__ double midpoint(
    const double* highs, const double* lows, int end_idx, unsigned int period, int offset
) {
    const double h = highest_high(highs, end_idx, period, offset);
    const double l = lowest_low(lows, end_idx, period, offset);
    if (isnan(h) || isnan(l)) return CUDART_NAN;
    return (h + l) * 0.5;
}

// Ichimoku cloud_top / cloud_bottom. displacement = kijun. Returns false if
// the buffer lacks `senkou_b.max(kijun).max(tenkan) + kijun` bars.
__device__ bool compute_ichimoku(
    const double* highs, const double* lows, int end_idx,
    unsigned int tenkan, unsigned int kijun, unsigned int senkou_b,
    double* out_top, double* out_bottom
) {
    const int displacement = (int)kijun;
    const unsigned int max_p = max(senkou_b, max(kijun, tenkan));
    if (end_idx + 1 < (int)max_p + displacement) return false;
    const double t_disp = midpoint(highs, lows, end_idx, tenkan, displacement);
    const double k_disp = midpoint(highs, lows, end_idx, kijun, displacement);
    if (isnan(t_disp) || isnan(k_disp)) return false;
    const double senkou_a = (t_disp + k_disp) * 0.5;
    const double senkou_b_val = midpoint(highs, lows, end_idx, senkou_b, displacement);
    if (isnan(senkou_b_val)) return false;
    *out_top = fmax(senkou_a, senkou_b_val);
    *out_bottom = fmin(senkou_a, senkou_b_val);
    return true;
}

__device__ inline double ema_update(double prev, double price, unsigned int period, bool init) {
    if (!init) return price;
    const double a = 2.0 / ((double)period + 1.0);
    return a * price + (1.0 - a) * prev;
}

__device__ inline double adaptive_blend(double adx, double cutoff) {
    return 1.0 / (1.0 + exp(-(adx - cutoff) / 5.0));
}

// Insert a lot into a sorted-ascending-by-price array. Returns the lot count.
// `lots` capacity assumed >= 4096 (the cap is per-thread local memory).
__device__ unsigned int insert_lot_sorted(Lot* lots, unsigned int count, Lot lot) {
    unsigned int pos = 0;
    while (pos < count && lots[pos].price < lot.price) ++pos;
    for (unsigned int i = count; i > pos; --i) lots[i] = lots[i - 1];
    lots[pos] = lot;
    return count + 1;
}

__device__ double upper_half_avg(const Lot* lots, unsigned int count) {
    const unsigned int half = count / 2;
    if (half == 0) return 0.0;
    double sum = 0.0;
    for (unsigned int i = 0; i < half; ++i) sum += lots[i].price;
    return sum / (double)half;
}
__device__ double lower_half_avg(const Lot* lots, unsigned int count) {
    const unsigned int half = count / 2;
    if (half == 0) return 0.0;
    double sum = 0.0;
    for (unsigned int i = 0; i < half; ++i) sum += lots[count - 1 - i].price;
    return sum / (double)half;
}

// ── Main kernel ───────────────────────────────────────────────────────────

// Lot capacity per thread. Production's MAX_LOTS is 4096, but per-thread
// local-mem cost is sizeof(Lot)*N = 16N bytes. At 4096 this is 64 KiB per
// thread — prohibitive for register-bound launches. We cap at 256 here,
// which fits cash-constrained backtests at $10k baseline (typical run uses
// ~100 lots before cash runs out). The kernel respects the smaller of
// (cap_param, this local cap).
#define KERNEL_LOT_CAP 256

extern "C" __global__ void walk_forward_backtest(
    const double* __restrict__ opens,
    const double* __restrict__ highs,
    const double* __restrict__ lows,
    const double* __restrict__ closes,
    const double* __restrict__ volumes,
    int n_bars,

    const int* __restrict__ segment_starts,
    const int* __restrict__ segment_ends,
    int n_segments,

    const SampledConfig* __restrict__ configs,
    unsigned int n_configs,

    double initial_balance,
    double broker_fee_bps,
    double slippage_bps,
    double quantity_per_lot,
    unsigned int max_lots_cap,

    SegmentResult* __restrict__ results
) {
    const unsigned int tid = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int total = n_configs * (unsigned int)n_segments;
    if (tid >= total) return;

    const unsigned int config_idx = tid / (unsigned int)n_segments;
    const unsigned int segment_idx = tid % (unsigned int)n_segments;
    const SampledConfig cfg = configs[config_idx];

    const int seg_start = segment_starts[segment_idx];
    const int seg_end = segment_ends[segment_idx];
    if (seg_end <= seg_start || seg_end > n_bars) {
        SegmentResult r = { initial_balance, 0.0, 0.0, 0, 0, 0 };
        results[tid] = r;
        return;
    }

    // Cost model.
    const double rate_combined = fmin(
        (fmax(broker_fee_bps, 0.0) + fmax(slippage_bps, 0.0)) / 10000.0, 0.99);
    const double half_spread = fmin(fmax(rate_combined * 0.25, 0.0), 0.10);
    const int max_history = (int)max((unsigned int)50, cfg.ema_long_period);
    const double user_lot = quantity_per_lot;
    const unsigned int lot_cap = min(max_lots_cap, (unsigned int)KERNEL_LOT_CAP);

    // Running state.
    double cash = initial_balance;
    double ema_short = 0.0, ema_long = 0.0, macd_signal = 0.0;
    bool warm_s = false, warm_l = false, warm_macd = false;
    Lot lots[KERNEL_LOT_CAP];
    unsigned int lots_count = 0;
    double peak_equity = initial_balance;
    double max_dd = 0.0;
    unsigned int total_trades = 0;
    unsigned int winning = 0, losing = 0;

    const double selling_exp = fmin(fmax(cfg.selling_exponent, 0.0), 5.0);
    const double buying_exp = fmin(fmax(cfg.buying_exponent, 0.0), 2.5);

    for (int bar = seg_start; bar < seg_end; ++bar) {
        const double cur = closes[bar];

        ema_short = ema_update(ema_short, cur, cfg.ema_short_period, warm_s); warm_s = true;
        ema_long = ema_update(ema_long, cur, cfg.ema_long_period, warm_l); warm_l = true;
        const double macd_line = ema_short - ema_long;
        macd_signal = ema_update(macd_signal, macd_line, cfg.signal_period, warm_macd); warm_macd = true;

        const int win_start = (bar + 1 > max_history) ? (bar + 1 - max_history) : seg_start;
        const int buffer_len = bar - win_start + 1;

        const double sb = cfg.sensitivity_buy;
        const double ss = cfg.sensitivity_sell;
        const double regime_cutoff = cfg.regime_adx_threshold;
        const bool needs_adx = cfg.strategy_mode == 2
            || cfg.adx_filter_min > 0.0 || cfg.adx_filter_max > 0.0;
        double adx_val = CUDART_NAN;
        bool has_adx = false;
        if (needs_adx) {
            adx_val = compute_adx_wilder(highs, lows, closes, win_start, bar, cfg.adx_period);
            has_adx = !isnan(adx_val);
        }
        double mode_blend;
        if (cfg.strategy_mode == 1) mode_blend = 1.0;
        else if (cfg.strategy_mode == 2) mode_blend = adaptive_blend(has_adx ? adx_val : regime_cutoff, regime_cutoff);
        else mode_blend = 0.0;
        const double mr_w = 1.0 - mode_blend;
        const double tf_w = mode_blend;

        double buy_pts = 0.0, sell_pts = 0.0;
        if (cur > 0.0) {
            // EMA.
            if (ema_short > 0.0 && ema_long > 0.0) {
                const double dip = pow(fmax(ema_long / ema_short, 0.0), cfg.ema_exponent);
                const double mom = pow(fmax(ema_short / ema_long, 0.0), cfg.ema_exponent);
                buy_pts += (mr_w * dip + tf_w * mom) * (1.0 + sb);
                sell_pts += (mr_w * mom + tf_w * dip) * (1.0 + ss);
            }
            // Bollinger.
            if (buffer_len >= (int)cfg.bollinger_period) {
                double bb_upper, bb_lower;
                compute_bollinger(closes, bar, cfg.bollinger_period, cfg.bollinger_stddev, &bb_upper, &bb_lower);
                if (!isnan(bb_upper) && bb_upper > 0.0 && bb_lower > 0.0) {
                    const double be = cfg.bollinger_exponent;
                    const double buy_dip = pow(fmax(bb_lower / cur, 0.0), be);
                    const double buy_brk = pow(fmax(cur / bb_upper, 0.0), be);
                    const double sell_rip = pow(fmax(cur / bb_upper, 0.0), be);
                    const double sell_brk = pow(fmax(bb_lower / cur, 0.0), be);
                    buy_pts += (mr_w * buy_dip + tf_w * buy_brk) * (1.0 + sb);
                    sell_pts += (mr_w * sell_rip + tf_w * sell_brk) * (1.0 + ss);
                }
            }
            // MACD.
            if (fabs(macd_signal) > 0.0) {
                buy_pts += pow(fmax(macd_line / macd_signal, 0.0), cfg.macd_exponent) * (1.0 + sb);
            }
            if (fabs(macd_line) > 0.0) {
                sell_pts += pow(fmax(macd_signal / macd_line, 0.0), cfg.macd_exponent) * (1.0 + ss);
            }
            // RSI. Legacy (rsi_mode==0): full-buffer RSI gated on ema_long+1
            // (never fires for the searched ema_long range). Wilder
            // (rsi_mode==1): Wilder RSI of length rsi_period, gated on
            // rsi_period+1.
            double rsi = CUDART_NAN;
            if (cfg.rsi_mode == 1u) {
                if (buffer_len >= (int)cfg.rsi_period + 1)
                    rsi = compute_rsi_wilder(closes, win_start, bar, cfg.rsi_period);
            } else if (buffer_len >= (int)cfg.ema_long_period + 1) {
                rsi = compute_rsi_window(closes, win_start, bar);
            }
            if (!isnan(rsi)) {
                const double re = cfg.rsi_exponent;
                buy_pts += pow(fmax((30.0 - rsi) / 120.0 + 1.0, 0.0) / 10.0, re) * (1.0 + sb);
                sell_pts += pow(fmax((rsi - 70.0) / 120.0 + 1.0, 0.0) / 10.0, re) * (1.0 + ss);
            }
            // VWAP.
            const double vwap = compute_vwap_window(closes, volumes, win_start, bar);
            if (!isnan(vwap) && vwap > 0.0) {
                const double ve = cfg.vwap_exponent;
                const double below = pow(fmax(vwap / cur, 0.0), ve);
                const double above = pow(fmax(cur / vwap, 0.0), ve);
                buy_pts += (mr_w * below + tf_w * above) * (1.0 + sb);
                sell_pts += (mr_w * above + tf_w * below) * (1.0 + ss);
            }
            // Ichimoku.
            const int ich_needed = (int)max(cfg.senkou_span_b_period,
                                            max(cfg.kijun_period, cfg.tenkan_period))
                                 + (int)cfg.kijun_period;
            if (buffer_len >= ich_needed) {
                double cloud_top, cloud_bottom;
                if (compute_ichimoku(highs, lows, bar, cfg.tenkan_period, cfg.kijun_period,
                                     cfg.senkou_span_b_period, &cloud_top, &cloud_bottom)) {
                    const double ie = cfg.ichimoku_exponent;
                    if (cloud_top > 0.0) {
                        buy_pts += pow(fmax(cur / cloud_top, 0.0), ie) * (1.0 + sb);
                    }
                    sell_pts += pow(fmax(cloud_bottom / cur, 0.0), ie) * (1.0 + ss);
                }
            }
            // Donchian breakout boost.
            if (tf_w > 0.0) {
                const unsigned int dn = max((unsigned int)20, cfg.donchian_period);
                if (buffer_len >= (int)dn) {
                    const double upper = highest_high(highs, bar, dn, 0);
                    const double lower = lowest_low(lows, bar, dn, 0);
                    double adx_scale = 1.0;
                    if (has_adx && adx_val > 0.0) {
                        adx_scale = fmin(fmax(adx_val / regime_cutoff, 1.0), 4.0);
                    }
                    const double be = cfg.bollinger_exponent;
                    if (!isnan(upper) && upper > 0.0 && cur > upper) {
                        buy_pts += tf_w * pow(fmax(cur / upper, 0.0), be) * (1.0 + sb) * adx_scale;
                    }
                    if (!isnan(lower) && lower > 0.0 && cur < lower) {
                        sell_pts += tf_w * pow(fmax(lower / cur, 0.0), be) * (1.0 + ss) * adx_scale;
                    }
                }
            }
            // Soft ADX gate.
            double adx_w = 1.0;
            if (has_adx) {
                if (cfg.adx_filter_min > 0.0) {
                    double r = adx_val / cfg.adx_filter_min;
                    r = fmin(fmax(r, 0.25), 1.5);
                    adx_w *= r;
                }
                if (cfg.adx_filter_max > 0.0) {
                    double r = cfg.adx_filter_max / fmax(adx_val, 1e-6);
                    r = fmin(fmax(r, 0.25), 1.5);
                    adx_w *= r;
                }
            }
            buy_pts *= adx_w;
            sell_pts *= adx_w;
        }

        // Position-aware pressure (sensitivity NOT applied).
        if (lots_count >= 2) {
            if (selling_exp > 0.0) {
                const double uha = upper_half_avg(lots, lots_count);
                if (uha > 0.0) {
                    const double extra = pow(fmax(cur / uha, 0.0), selling_exp);
                    if (isfinite(extra) && extra > 0.0) sell_pts += extra;
                }
            }
            if (buying_exp > 0.0) {
                const double lha = lower_half_avg(lots, lots_count);
                if (lha > 0.0 && cur > 0.0) {
                    const double extra = pow(fmax(lha / cur, 0.0), buying_exp);
                    if (isfinite(extra) && extra > 0.0) buy_pts += extra;
                }
            }
        }

        // Threshold gate.
        const double total_strength = buy_pts + sell_pts;
        const double diff = buy_pts - sell_pts;
        const bool triggered = total_strength > 0.0 && fabs(diff) > total_strength * cfg.threshold;
        if (triggered) {
            if (diff > 0.0 && lots_count < lot_cap) {
                const double fill = cur * (1.0 + half_spread);
                if (fill > 0.0 && cash > 0.0) {
                    const double max_aff = (cash * 0.99) / fill;
                    const double target = (user_lot > 0.0) ? fmin(user_lot, max_aff) : (cash * 0.10) / fill;
                    const double notional = target * fill;
                    if (target > 0.0 && notional >= 1.0) {
                        cash -= notional;
                        Lot new_lot = { fill, target };
                        lots_count = insert_lot_sorted(lots, lots_count, new_lot);
                        total_trades += 1;
                    }
                }
            } else if (diff < 0.0 && lots_count > 0) {
                const double fill = cur * (1.0 - half_spread);
                const double amount = lots[0].amount;
                if (amount > 0.0) {
                    // Pop `amount` from the front (cheapest) lots.
                    double to_sell = amount;
                    double gross = 0.0, basis = 0.0;
                    while (to_sell > 0.0 && lots_count > 0) {
                        const Lot front = lots[0];
                        const double take = fmin(front.amount, to_sell);
                        gross += take * fill;
                        basis += take * front.price;
                        if (take >= front.amount - 1e-12) {
                            // Remove front (shift left).
                            for (unsigned int i = 0; i + 1 < lots_count; ++i) lots[i] = lots[i + 1];
                            --lots_count;
                        } else {
                            lots[0].amount -= take;
                        }
                        to_sell -= take;
                    }
                    const double net = fmax(gross * (1.0 - rate_combined), 0.0);
                    cash += net;
                    const double real = gross - basis;
                    total_trades += 1;
                    if (real > 0.0) ++winning; else ++losing;
                }
            }
        }

        // Mark-to-market equity + drawdown.
        double pos_qty = 0.0;
        for (unsigned int i = 0; i < lots_count; ++i) pos_qty += lots[i].amount;
        const double equity = cash + pos_qty * cur;
        if (equity > peak_equity) peak_equity = equity;
        if (peak_equity > 0.0) {
            const double dd = (peak_equity - equity) / peak_equity * 100.0;
            if (dd > max_dd) max_dd = dd;
        }
    }

    // Flatten remaining lots at the last close.
    if (lots_count > 0) {
        const double last_close = closes[seg_end - 1];
        const double fill = last_close * (1.0 - half_spread);
        double gross = 0.0, basis = 0.0;
        for (unsigned int i = 0; i < lots_count; ++i) {
            gross += lots[i].amount * fill;
            basis += lots[i].amount * lots[i].price;
        }
        cash += fmax(gross * (1.0 - rate_combined), 0.0);
        if (gross - basis > 0.0) ++winning; else ++losing;
        total_trades += 1;
        lots_count = 0;
    }

    const double final_balance = cash;
    const double return_pct = (initial_balance > 0.0)
        ? (final_balance - initial_balance) / initial_balance * 100.0
        : 0.0;

    SegmentResult r;
    r.final_balance = final_balance;
    r.max_drawdown_pct = max_dd;
    r.return_pct = return_pct;
    r.total_trades = total_trades;
    r.winning_lots = winning;
    r.losing_lots = losing;
    results[tid] = r;
}
