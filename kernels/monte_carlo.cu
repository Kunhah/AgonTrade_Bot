// GPU Monte Carlo kernel — standalone research artifact, NOT used by the
// production API. Mirrors the GBM model from research.rs::run_monte_carlo
// (legacy variant): per-step log-return shock, smooth cost drag, geometric
// funding decay, max-drawdown tracking. One thread per simulation path.
//
// Compiled to PTX by build.rs (only when --features gpu) and loaded at
// runtime by src/bin/gpu_monte_carlo.rs via the cust crate.
//
// Notes:
//   * Uses double precision throughout — matches the f64 Rust port. On
//     consumer GPUs FP64 throughput is much lower than FP32; for the
//     iteration counts we care about (1e5–1e7) this is still vastly faster
//     than CPU, and keeps the output bit-comparable to the Rust reference.
//   * RNG is cuRAND's XORWOW with per-thread state seeded from (seed, tid).
//     This gives uncorrelated streams across threads.

#include <curand_kernel.h>

extern "C" __global__ void monte_carlo_gbm(
    unsigned int iterations,
    unsigned int steps,
    double initial_balance,
    double mu_log,
    double sigma_log,
    double cost_rate,
    double gas_cost_quote,
    double trades_per_step,
    double funding_per_step,
    double* finals,
    double* drawdowns,
    unsigned long long seed
) {
    unsigned int tid = blockIdx.x * blockDim.x + threadIdx.x;
    if (tid >= iterations) return;

    // Per-thread RNG state. Each thread gets a distinct subsequence so paths
    // are independent.
    curandStateXORWOW_t rng;
    curand_init(seed, tid, 0, &rng);

    double balance = initial_balance;
    double peak = initial_balance;
    double worst_dd = 0.0;

    // Precompute the smooth-cost retention factor once per path. Matches
    // research.rs::apply_trade_cost when trades_per_step is a real-valued
    // expected count per step.
    double retained_per_trade = 1.0 - cost_rate;
    if (retained_per_trade < 0.0) retained_per_trade = 0.0;
    if (retained_per_trade > 1.0) retained_per_trade = 1.0;
    const double cost_mul = (cost_rate > 0.0 && trades_per_step > 0.0)
        ? pow(retained_per_trade, trades_per_step)
        : 1.0;
    const double gas_drag = (gas_cost_quote > 0.0 && trades_per_step > 0.0)
        ? gas_cost_quote * trades_per_step
        : 0.0;

    for (unsigned int s = 0; s < steps; ++s) {
        // Box-Muller via cuRAND's normal sampler. Use the log-return form
        // balance *= exp(mu + sigma * z) so the arithmetic mean isn't biased
        // upward (which `balance *= 1 + r` would do).
        double z = curand_normal_double(&rng);
        balance *= exp(mu_log + sigma_log * z);

        if (cost_mul < 1.0) {
            balance *= cost_mul;
        }
        if (gas_drag > 0.0) {
            balance -= gas_drag;
            if (balance < 0.0) balance = 0.0;
        }
        if (funding_per_step < 1.0) {
            balance *= funding_per_step;
        }

        if (balance < 1e-9) balance = 1e-9;
        if (balance > peak) peak = balance;
        if (peak > 0.0) {
            double dd = (peak - balance) / peak;
            if (dd > worst_dd) worst_dd = dd;
        }
    }

    finals[tid] = balance;
    drawdowns[tid] = worst_dd;
}
