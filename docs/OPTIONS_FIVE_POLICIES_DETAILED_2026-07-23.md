# The Five Options "Policies" — Full Detail + Results

**Date:** 2026-07-23
**What this is:** the deep-dive companion to `OPTIONS_STRUCTURES_EXPLAINED_2026-07-23.md`. Every
options structure we tested is a way to **sell (or buy) insurance on Bitcoin's price.** This doc
documents each one in full: exactly what it is, the trade mechanics, the money numbers, *why* it
behaved the way it did, and its crash exposure.

**Running example used throughout:** you are insuring **$10,000 of Bitcoin exposure** for **one
month** at a time. Bitcoin is at $100,000. (The `%/yr` figures are returns on that notional across
~12 non-overlapping months per year, net of modelled bid/ask + per-leg fees.)

**Two test windows:**
- **CALM** — the original 2.45-year window (2023-10 → 2026-03), which contained **no crash**.
- **HONEST** — the extended 4.25-year window (2022-01 → 2026-03) that includes the **LUNA (May 2022)
  and FTX (Nov 2022) crashes** (DVOL spiked to ~114 in both vs ~44 in calm 2024).

**Delta (Δ) in one line:** how far the strike sits from today's price. 25Δ ≈ ~25% chance of being
hit (moderately far out). ATM = at-the-money = right at the current price (50Δ), the most sensitive
and most valuable spot. Lower Δ = further out = safer = smaller premium.

| Policy | CALM | HONEST | Premium collected | Crash (−40% month) | Verdict |
|---|---:|---:|---:|---:|---|
| short strangle 25Δ | +25.5% | **+12.6%** | ~$500 (5%) | **−$2,400** (−24%) | small edge, big tail |
| put-skew condor | +19.9% | **+7.4%** | ~$340 (3.4%) | **−$900** (−9%) | safe, barely profitable |
| symmetric condor 20Δ | +6.3% | **0.0%** | ~$200 (2%) | −$500 (−5%) | too thin, nets zero |
| short straddle ATM | −48.1% | **−8.7%** | ~$1,300 (13%) | **−$2,700** (−27%) | fat premium, hair-trigger |
| LONG straddle ATM | −43.8% | **−62.3%** | you PAY ~$1,300 | **+$2,700** (+27%) | structural loser (the control) |

*(Numbers are pooled BTC+ETH from `options_offline_verdict`; the "$" figures scale the measured
%-of-spot to the $10k example.)*

---

## Policy 1 — Short strangle 25Δ · "far-out insurance"

### What it is
You sell **two** options at once, both far from the current price:
- a **call** ~11% *above* $100k (i.e. a promise to cover losses if BTC rockets past ~$111k), and
- a **put** ~11% *below* (cover losses if BTC crashes below ~$89k).

You collect **~$500** up front. You keep all of it as long as BTC finishes the month **inside a wide
~±15% band** (roughly $85k–$115k). Only if it breaks out do you start paying.

### The mechanics / numbers
- **Premium collected:** ~4.8% of spot (~$500).
- **Profit zone:** ±15.2% — a very wide band; BTC has to move a lot to hurt you.
- **How trades ended (BTC):** 92% hit the take-profit (you won), only **8% hit the stop-loss**, and
  each stop cost **−16.5%** (~−$1,650).

### Why +25.5% in the CALM window
Simple: in a calm market, BTC almost never moved more than 15% in a month, so you won ~92% of the
time. A ~$500 premium collected ~11 winning months a year, with rare small losses, compounds to a
big-looking annual return.

### Why it halved to +12.6% in the HONEST window
The crashes **are** the >15% moves that break the band. Adding LUNA and FTX simply added the losing
months that the calm window never had. Each ~−16.5% loss erases about three ~$500 wins. Half the
"edge" was just the absence of crashes.

### Crash exposure (the tail)
- **Worst historical trade:** −16.5%. **Return distribution is heavily left-skewed** (skew −2.95,
  fat tails): win small often, lose big rarely.
- **"One loss = 6.7 wins":** one bad month at the *historical* worst already erases 6.7 good ones.
- **Stress test — a −40% month costs −24% (~−$2,400); a −60% month costs −44% (~−$4,400).** The true
  worst is far bigger than anything in the sample.
- **Naked** — there is no cap on the loss; a −70% gap keeps hurting.

**Bottom line:** a real but modest edge (~+12%/yr) sitting on top of an uncapped crash tail that
detonates every few years.

---

## Policy 2 — Put-skew condor · "far-out insurance + you buy your own backup"

### What it is
Exactly the strangle above (sell a call + a put), **but you also BUY two cheaper, further-out
options** as protection for yourself — a "seatbelt." If BTC blows through your sold strikes, your
own bought options start paying *you*, capping your loss.

"**Put-skew**" means the put you sell is placed a bit closer/richer than the call, because downside
insurance is always in higher demand in crypto (everyone fears the crash), so it pays more.

### The mechanics / numbers
- **Premium collected (net):** ~3.4% (~$340) — *less* than the strangle, because the seatbelt costs
  ~$160/month.
- **Profit zone:** ±14.2%.
- **How trades ended (BTC):** 75% take-profit, **8% stop**, but each stop only cost **−6.3%** — a
  quarter of the naked strangle's loss. That's the seatbelt working.

### Why +19.9% in CALM (less than the strangle)
You're collecting less premium (you spent part of it on protection), so in calm times when the
protection never pays off, you simply make less than the naked seller. Insurance you buy and never
use is pure cost.

### Why it fell harder to +7.4%
This is the key trade-off. In a crash the seatbelt is fantastic — you lose ~$900 instead of ~$2,400.
**But you pay ~$160 for that seatbelt every single month, crash or no crash.** Its margin is thin to
begin with, so once the honest window adds more losing/marginal months, the constant protection cost
eats a *larger fraction* of a *smaller* pie. Safer in the disaster, permanent drag the rest of the
time.

### Crash exposure (the tail)
- **Worst historical trade:** −6.3%. **Left-skewed but tame** (skew −1.32).
- **Stress test — a −40% month costs only −9% (~−$900); a −60% month, also only −9%.** The bought
  wings cap the catastrophe almost completely. This is the honest, survivable version of vol-selling.

**Bottom line:** it cannot blow up — but it barely out-earns zero once the crashes are in-sample.
You are paying, forever, for a seatbelt you use once a decade.

---

## Policy 3 — Symmetric condor 20Δ · "even-further-out insurance + backup"

### What it is
The same protected structure as Policy 2, but it sells its options **even further from the price**
(20Δ instead of 25Δ) and symmetrically on both sides — and it *still* buys the protective wings.

### The mechanics / numbers
- **Premium collected (net):** ~2.0% (~$200) — the **thinnest** of any seller here.
- **Profit zone:** ±15.3% (wide, because the sold strikes are far out).
- **How trades ended (BTC):** 83% take-profit, 17% stop at only **−5.0%** each.

### Why only +6.3% in CALM
It's collecting almost nothing per month. It wins the vast majority of the time, but each win is
tiny, so even a perfect calm year adds up to little.

### Why it landed on exactly 0.0%
This is the **marginal case that proves the point.** The premium (~$200) is so thin that once the
honest window adds real losing months, the small wins and small losses **cancel out** — the edge
lands on precisely zero. When your margin is razor-thin, any real-world losses erase it entirely.

### Crash exposure (the tail)
- **Worst historical trade:** −5.4%; **stress test −40% month = −5%, −60% month = −5%.** Extremely
  well capped (wide strikes + wings). It is the *safest* structure — and it makes nothing.

**Bottom line:** so cautious there's no money left to earn. A perfect illustration that in options,
safety and profit are the same dial turned in opposite directions.

---

## Policy 4 — Short straddle ATM · "insurance right at today's price" (the weird one)

### What it is
You sell a call **and** a put **both at $100k** — right where BTC is trading now. Because an
at-the-money bet is far more likely to move against you, buyers pay a **huge premium (~$1,300, 13%)**.
But your safe zone is narrow, and — the critical part — an ATM position's value **swings violently**
as the price moves, even intra-month.

### The mechanics / numbers
- **Premium collected:** ~12.5% (~$1,250) — by far the fattest.
- **Profit zone:** ±12.3% — *narrower* than the strangle, despite collecting more.
- **How trades ended (BTC):** only 57% take-profit; a huge **29% hit the stop-loss** (vs 8% for the
  strangle), and each stop cost **−24.1%** (~−$2,400).

### Why it LOST −48% even in the CALM window (the puzzle)
It lost money in a *calm* market, which looks impossible for a vol-seller. The culprit is the
auto-stop at −200% of premium (≈ −25%). Because an ATM straddle's value lurches so hard with every
wiggle, ordinary moves kept tripping that stop — you got shaken out on **29% of trades**, each a
−24% hit, *before* the position could quietly expire profitable. In the small calm sample a run of
these stop-outs dominated → −48%.

### Why it "improved" to −8.7% with more data
Counter-intuitive but important: the −48% was mostly **small-sample bad luck** — a few unlucky stop
sequences in a tiny sample. With the fuller window its *true* behaviour emerged: roughly break-even,
slightly negative. **The lesson: with few trades, even the SIGN of a result can be noise** — the
calm window over-punished this structure just as much as it over-rewarded the strangle.

### Crash exposure (the tail)
- **Worst historical trade:** −25.9%; **max drawdown 29.6%.**
- **Stress test — a −40% month costs −27% (~−$2,700); a −60% month, −47%.** Naked and violent.

**Bottom line:** the fattest bait with the worst trap. High premium + narrow band + a hair-trigger
stop = a machine that keeps stopping you out. And its headline numbers are the noisiest in the set.

---

## Policy 5 — LONG straddle ATM · "you BUY the insurance instead" (the control)

### What it is
The **opposite** of everything above, and the one we ran deliberately as a sanity check. Instead of
*selling* insurance you **buy** it: a call and a put, both at $100k. You **pay ~$1,300** up front,
and you profit only if BTC makes a **big move in either direction** (bigger than the premium, ~13%).

### The mechanics / numbers
- **Premium PAID:** ~12.7% (~$1,270) — a cost, not income.
- **Profit zone:** you need BTC to move **more than ~±13%** to make money; the "profit zone" is
  everything *outside* ±13% (a mirror of the sellers).
- **How trades ended (BTC):** only 17% hit take-profit; 83% expired — mostly worthless.

### Why −43.8% in CALM
In a calm market prices didn't move enough to pay off your expensive insurance, so it expired
worthless month after month. You paid the premium over and over and collected nothing.

### Why it got even WORSE with crashes (−62.3%)
You'd expect a "bet on chaos" to *love* crashes — so why worse? Because this is the **mirror of the
sellers, and it exists to prove one thing: the insurance premium is real and it belongs to the
SELLER.** Buying insurance is a structural loser — crypto, even *with* crashes, doesn't move enough,
often enough, to pay for owning insurance all the time. More data just piled on more of that steady
bleed. **The buyer reliably loses — which is the strongest possible proof that the sellers' edge is
genuine, not an accident.**

### Crash exposure (the tail)
- Its "tail" is inverted: it **profits** in a crash (**+27% in a −40% month, +47% in a −60% month**)
  and bleeds the rest of the time. It is, in effect, a **hedge** — expensive insurance you'd buy to
  protect a portfolio, not a standalone money-maker.

**Bottom line:** a reliable loser *held indiscriminately* — and precisely because it loses on average,
it confirms selling vol has a real edge. **But it is NOT a uniform loser:** a dedicated filter search
(`long_straddle_search.rs`, full results in `LONG_STRADDLE_SEARCH_2026-07-23.md`) found that **buying
vol after an unusually calm / compressed period profits** (+11 to +29%/yr in-sample) — the mirror of
the sellers' "sell after a spike," both being *volatility mean-reversion*. That pocket is a **lead,
not a proven edge** (≈30-trade samples, multiple-testing exposure, exit-rule fragility, no per-coin or
out-of-sample confirmation yet). Notably, buying when *implied* vol is "cheap" did **not** work — only
when *realized* vol was low; cheap insurance is usually cheap for a good reason.

---

## The unifying law: premium and safety are the same dial

| If you sell… | You collect… | In a −40% crash you… | Blow-up risk |
|---|---|---|---|
| far out (strangle 25Δ) | modest (~$500) | lose big (~−$2,400) | **uncapped** |
| at the money (straddle) | fat (~$1,300) | lose big **and** get stopped out constantly | **uncapped** |
| far out + seatbelt (put-skew condor) | thin (~$340) | capped (~−$900) | capped |
| very far out + seatbelt (sym. condor) | tiny (~$200) | tiny (~−$500) | capped |
| you BUY it (long straddle) | nothing (you pay ~$1,300) | you PROFIT (~+$2,700) | it's a hedge |

**Read the middle column and the last column together and the whole thing collapses to one
sentence:** *the premium you collect is exactly your pay for the crash risk you carry.* Turn the dial
toward more income (sell closer, skip the seatbelt) and you turn it toward a bigger hidden bomb. Turn
it toward safety (further out, buy the wings) and the income shrinks to nothing. Buy protection and
you hand the whole premium back.

**This is not a flaw in the strategies — it's the market pricing risk correctly.** There is no
structure in the table that is both juicy and safe, and there was never going to be.

### Verdict across all five
Selling crypto volatility is a **real but small** edge (~+12%/yr for the OTM strangle on honest
data), riding on a **−25% to −50% single-crash tail** that one crypto crash every few years will
hit. The only versions that survive contact with a crash (the condors) cap the loss at ~−9% by
paying for wings — and then earn so little the deflated Sharpe can't tell them from zero. **UNRATIFIED.**
If ever shipped it must be the **defined-risk (condor) version, sized for a −40% gap, and framed as
"small premium, capped tail" — never as "income,"** which is the exact framing that has ended every
retail vol-seller in history.

---

_Numbers from `cargo run --release --bin options_offline_verdict --target-dir target-local`
(premiums, profit zones, exit-reason %s, stress ladder, tail statistics). See
`OPTIONS_CRASH_INCLUSIVE_RETEST_2026-07-23.md` for the full stress ladder and tail tables, and
`OPTIONS_STRUCTURES_EXPLAINED_2026-07-23.md` for the plain-English "why" and the market-timing
discussion._
