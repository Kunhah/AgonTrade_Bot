#!/usr/bin/env python3
"""
Download 5m history for a batch of additional liquid alts (Phase: widen the edge
surface). Reuses download_past_data.download_and_extract. Skips months that 404
(newer listings simply have fewer months). Idempotent — re-running only fetches
missing files.

Usage: python3 scripts/download_alts.py
"""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from download_past_data import download_and_extract

# Liquid alts NOT already in past_data. Full-history ones first, then newer
# listings (download_and_extract tolerates missing months).
NEW_ALTS = [
    "TRXUSDT","NEARUSDT","ATOMUSDT","FILUSDT","UNIUSDT","ETCUSDT","XLMUSDT",
    "INJUSDT","AAVEUSDT","ALGOUSDT","SANDUSDT","MANAUSDT","GALAUSDT","RUNEUSDT",
    "ICPUSDT","HBARUSDT","VETUSDT","FETUSDT",
    # newer listings (~2023+): shorter history, still testable on later folds
    "APTUSDT","ARBUSDT","OPUSDT","SUIUSDT","TIAUSDT",
]

MONTHS = []
for y in range(2022, 2027):
    for m in range(1, 13):
        if (y, m) > (2026, 3): break
        MONTHS.append(f"{y:04d}-{m:02d}")

if __name__ == "__main__":
    out = os.environ.get("EPOCHALQUANT_PAST_DATA_DIR", "past_data")
    for sym in NEW_ALTS:
        try:
            download_and_extract(sym, "5m", MONTHS, output_dir=out)
            print(f"[done] {sym}", flush=True)
        except Exception as e:
            print(f"[err ] {sym}: {e}", flush=True)
    print("ALL DOWNLOADS COMPLETE", flush=True)
