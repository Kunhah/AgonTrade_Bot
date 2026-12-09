#!/usr/bin/env python3
"""Rebuild per-bot realized P&L, metrics and counters from trading_history.

Until the counter-binding fix, every SELL failed to update
bot_performance_counters / bot_performance_metrics, and many SELLs were stored
with profit_loss = 0. This replays each bot's fills FIFO (same rules as
`record_bot_trade`: BUY cost includes its fee, SELL proceeds are net of fee,
a SELL with no recorded entry realizes only its matched part), fills in the
SELLs stored as 0, and writes the CQL that brings the three tables in line. It never touches the database
itself: review the CQL, then apply it with cqlsh.

Input is the cqlsh output of (PAGING OFF):

  SELECT bot_id, timestamp, trade_id, order_type, quantity, price,
         total_amount, profit_loss, execution_fee_cost, network_cost, status,
         TTL(profit_loss) FROM <ks>.trading_history;
  SELECT bot_id, total_trades, winning_trades FROM <ks>.bot_performance_counters;

Usage: recalc_bot_performance.py DUMP.txt OUT.cql [--keyspace epochalquant]

Bots whose history can't be replayed as one spot position are reported and
left untouched: multi-pair bots (fills carry no symbol, so lots of different
assets would be mixed) and bots whose opening fills carry their own P&L
(funding-fade / donchian paper ledgers).
"""
import argparse
import collections
import sys
from decimal import Decimal, getcontext

getcontext().prec = 40
ZERO = Decimal(0)


def dec(text):
    return ZERO if text in ("null", "") else Decimal(text)


def parse(path):
    fills, counters = collections.defaultdict(list), {}
    for line in open(path):
        cols = [c.strip() for c in line.split("|")]
        if len(cols) == 12 and cols[0] != "bot_id":
            fills[cols[0]].append(cols)
        elif len(cols) == 3 and cols[0] != "bot_id":
            counters[cols[0]] = tuple(0 if c == "null" else int(c) for c in cols[1:])
    return fills, counters


def replay(rows):
    """Returns (per-sell corrected pnl, open quantity)."""
    lots, fixed = collections.deque(), []
    for r in rows:
        qty, total = dec(r[4]), dec(r[6])
        costs = max(dec(r[8]), ZERO) + max(dec(r[9]), ZERO)
        if r[3].upper() == "BUY":
            lots.append([qty, total + costs])
            continue
        remaining, cost = qty, ZERO
        while remaining > 0 and lots:
            lot = lots[0]
            take = min(lot[0], remaining)
            part = lot[1] * take / lot[0]
            lot[0] -= take
            lot[1] -= part
            cost += part
            remaining -= take
            if lot[0] <= 0:
                lots.popleft()
        matched = qty - remaining
        pnl = ZERO if matched <= 0 else (total - costs) * matched / qty - cost
        fixed.append((r, pnl))
    return fixed, sum((lot[0] for lot in lots), ZERO)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dump")
    ap.add_argument("out")
    ap.add_argument("--keyspace", default="epochalquant")
    args = ap.parse_args()
    ks = args.keyspace

    fills, counters = parse(args.dump)
    out, skipped = [], []
    old_sum = new_sum = ZERO
    rewrites = 0
    for bot, rows in sorted(fills.items()):
        rows = sorted((r for r in rows if r[10].upper() != "FAILED"), key=lambda r: r[1])
        if not rows:
            continue
        prices = [dec(r[5]) for r in rows]
        if max(prices) > 5 * min(prices):
            skipped.append((bot, "multi-pair history"))
            continue
        if any(r[3].upper() == "BUY" and dec(r[7]) != 0 for r in rows):
            skipped.append((bot, "opening fills carry their own P&L"))
            continue

        fixed, _open = replay(rows)
        pnls = []
        for r, pnl in fixed:
            # Only fill in sells stored as 0. A non-zero stored value was
            # computed when the fill happened, possibly against an entry that
            # has since expired from the history, so it is kept as is.
            recorded = dec(r[7])
            pnl = (recorded if recorded != 0 else pnl).quantize(Decimal("0.00000001"))
            pnls.append(pnl)
            old_sum += dec(r[7])
            new_sum += pnl
            if pnl != dec(r[7]).quantize(Decimal("0.00000001")):
                rewrites += 1
                ttl = "" if r[11] == "null" else f" USING TTL {int(r[11])}"
                out.append(
                    f"UPDATE {ks}.trading_history{ttl} SET profit_loss = {pnl} "
                    f"WHERE bot_id = {bot} AND timestamp = '{r[1]}' AND trade_id = {r[2]};"
                )
        if pnls:
            out.append(
                f"UPDATE {ks}.bot_performance_metrics SET total_profit_loss = {float(sum(pnls))}, "
                f"max_profit = {float(max(max(pnls), ZERO))}, max_loss = {float(min(min(pnls), ZERO))}, "
                f"updated_at = toTimestamp(now()) WHERE bot_id = {bot};"
            )
        have_total, have_wins = counters.get(bot, (0, 0))
        d_total = len(rows) - have_total
        d_wins = sum(1 for p in pnls if p > 0) - have_wins
        if d_total or d_wins:
            out.append(
                f"UPDATE {ks}.bot_performance_counters SET total_trades = total_trades + {d_total}, "
                f"winning_trades = winning_trades + {d_wins} WHERE bot_id = {bot};"
            )

    with open(args.out, "w") as fh:
        fh.write("\n".join(out) + "\n")
    print(f"bots replayed: {len(fills) - len(skipped)}, skipped: {len(skipped)}")
    for bot, why in skipped:
        print(f"  skipped {bot}: {why}")
    print(f"sell rows to rewrite: {rewrites}")
    print(f"realized P&L recorded: {old_sum:.2f} -> recalculated: {new_sum:.2f}")
    print(f"statements written to {args.out}: {len(out)}")


if __name__ == "__main__":
    sys.exit(main())
