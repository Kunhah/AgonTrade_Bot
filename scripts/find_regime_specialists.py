#!/usr/bin/env python3
"""Find regime-specialist bots: tune existing configs to trade only during
their assigned market moment, validate, keep winners.

For each top (symbol, mode) config from /tmp/agon_multibot/:
  - Generate 3 regime-gated variants (bull-only, chop-only, bear-only)
  - Validate each via portfolio_backtest (single-bot)
  - Collect results; pick best variant per (symbol, regime)

Output: /tmp/agon_regime_specialists/<SYMBOL>_<MODE>_<REGIME>.json + .txt,
plus a summary CSV.

Regime classifier uses ADX=15 + 3-day hysteresis (looser than default
22/7d, which barely fires on the 2024-26 window).
"""
from __future__ import annotations

import concurrent.futures
import copy
import json
import re
import subprocess
import sys
from pathlib import Path

BINARY = "/home/kunhah/Code/AgonTrade/AgonTrade_Bot/target-local/release/portfolio_backtest"
IN_DIR = Path("/tmp/agon_multibot")
OUT_DIR = Path("/tmp/agon_regime_specialists")

# Regime gate definitions. Keyed by short name → trade_toggle dict.
REGIME_GATES = {
    "bull": dict(trade_bull_trending=True, trade_bear_trending=False,
                 trade_choppy_low_vol=False, trade_choppy_high_vol=False),
    "chop": dict(trade_bull_trending=False, trade_bear_trending=False,
                 trade_choppy_low_vol=True, trade_choppy_high_vol=True),
    "bear": dict(trade_bull_trending=False, trade_bear_trending=True,
                 trade_choppy_low_vol=False, trade_choppy_high_vol=False),
}

REGIME_FILTER_COMMON = dict(
    enabled=True,
    hysteresis_days=3,
    adx_trending_threshold=15.0,
    vol_high_threshold=0.85,
    classification_window_bars=168,
)


def write_variant(base_json: Path, regime: str) -> Path:
    base = json.loads(base_json.read_text())
    cfg = copy.deepcopy(base)
    cfg["bot"]["name"] = f"{base_json.stem}_{regime}"
    cfg["bot"]["regime_filter"] = {**REGIME_FILTER_COMMON, **REGIME_GATES[regime]}
    out = OUT_DIR / f"{base_json.stem}_{regime}.json"
    out.write_text(json.dumps(cfg, indent=2))
    return out


def parse_one_bot(out: str) -> dict | None:
    m = re.search(
        r"\s+(\S+)\s+(\S+)\s+initial \$\s*(\S+)\s+final \$\s*(\S+)\s+return\s+(\S+)%\s+dd\s+(\S+)%\s+sharpe (\S+\(.*?\)|None)\s+trades (\d+)",
        out,
    )
    if not m:
        return None
    sh = m.group(7)
    return {
        "name": m.group(1),
        "symbol": m.group(2),
        "final": float(m.group(4)),
        "return_pct": float(m.group(5)),
        "dd_pct": float(m.group(6)),
        "sharpe": None if sh == "None" else float(re.findall(r"-?\d+\.?\d*", sh)[0]),
        "trades": int(m.group(8)),
    }


def run_single(cfg_path: Path) -> dict | None:
    proc = subprocess.run(
        [BINARY, str(cfg_path)],
        capture_output=True, text=True, timeout=300,
    )
    (OUT_DIR / f"{cfg_path.stem}.txt").write_text(proc.stdout)
    return parse_one_bot(proc.stdout)


def main() -> int:
    OUT_DIR.mkdir(exist_ok=True, parents=True)

    base_configs = sorted(IN_DIR.glob("*.json"))
    tasks = []
    for base in base_configs:
        for regime in REGIME_GATES:
            v = write_variant(base, regime)
            tasks.append((base.stem, regime, v))

    print(f"Validating {len(tasks)} regime-gated variants (4-way parallel)…\n")
    results: list[dict] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(run_single, v): (s, r, v) for s, r, v in tasks}
        for fut in concurrent.futures.as_completed(futs):
            base_stem, regime, _ = futs[fut]
            try:
                row = fut.result()
            except Exception as exc:
                print(f"  [ERR] {base_stem}/{regime}: {exc}", flush=True)
                continue
            if row is None:
                continue
            row["base"] = base_stem
            row["regime"] = regime
            results.append(row)
            print(
                f"  {base_stem:<32} {regime:<5} return {row['return_pct']:>+7.2f}%  "
                f"dd {row['dd_pct']:>6.2f}%  trades {row['trades']:>4}",
                flush=True,
            )

    # Pick best variant per (symbol, regime) by risk-adjusted return.
    by_sym_regime: dict[tuple[str, str], list[dict]] = {}
    for r in results:
        sym = r["symbol"]
        by_sym_regime.setdefault((sym, r["regime"]), []).append(r)

    print("\n=== Best regime specialist per (symbol, regime) ===")
    winners: list[dict] = []
    for (sym, regime), candidates in sorted(by_sym_regime.items()):
        pos = [c for c in candidates if c["return_pct"] > 0 and c["trades"] > 10]
        if not pos:
            continue
        # Risk-adjusted: return / max(dd, 1)
        pos.sort(key=lambda c: -c["return_pct"] / max(c["dd_pct"], 1.0))
        winner = pos[0]
        winners.append(winner)
        print(
            f"  {sym:<9} {regime:<5} {winner['name']:<40} "
            f"return {winner['return_pct']:>+6.2f}%  dd {winner['dd_pct']:>5.2f}%  trades {winner['trades']:>4}"
        )

    # Write winners summary.
    out_summary = OUT_DIR / "winners.json"
    out_summary.write_text(json.dumps(winners, indent=2))
    print(f"\nWrote {len(winners)} regime-specialist winners to {out_summary}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
