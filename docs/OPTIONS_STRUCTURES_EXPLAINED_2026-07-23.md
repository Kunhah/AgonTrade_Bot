# Options Structures, Explained — What Each One Is and Why It Scored What It Did

**Date:** 2026-07-23
**Companion to:** `OPTIONS_CRASH_INCLUSIVE_RETEST_2026-07-23.md` (the numbers) — this doc is the
plain-English "why." Every options structure we tested is a flavour of **selling (or buying)
insurance on crypto's price.** You collect a premium up front and keep it if the price behaves;
you pay out if it doesn't.

The two columns throughout:
- **CALM** = the original 2.45-year window (2023-10 → 2026-03) that contained **no crash**.
- **HONEST** = the extended 4.25-year window that includes the **LUNA and FTX crashes**.

| Structure | CALM | HONEST |
|---|---:|---:|
| short strangle 25Δ | +25.5%/yr | +12.6%/yr |
| put-skew condor | +19.9%/yr | +7.4%/yr |
| symmetric condor 20Δ | +6.3%/yr | 0.0%/yr |
| short straddle ATM | −48.1%/yr | −8.7%/yr |
| LONG straddle ATM | −43.8%/yr | −62.3%/yr |

**Notation:** "Δ" (delta) ≈ how far the strike sits from the current price. 25Δ ≈ ~25% chance of
being hit (moderately far out). **ATM = at-the-money = right at the current price (50Δ)** — the most
sensitive, most valuable spot. Lower Δ = further out = safer = smaller premium.

---

## 1. Short strangle 25Δ · +25.5% → +12.6%

**What it is.** Sell a call ~11% *above* the price and a put ~11% *below* it. Collect ~5% premium,
keep it if the price stays inside a **wide ±15% band** for the month.

**Why +25.5% (calm).** Crypto rarely moved >15% in a month during the calm window, so the price
stayed inside the band almost every time — it won **92%** of trades. Small premium × very high win
rate × ~12 trades/yr = a big annual number.

**Why it halved to +12.6% (honest).** Crashes are *exactly* the >15% moves that break the band.
Adding LUNA/FTX added the losing months that were missing; each ~−16% loss erases about three wins.
**The drop is the price of the crashes the calm window was hiding.**

---

## 2. Put-skew condor · +19.9% → +7.4%

**What it is.** The same strangle (sell a call + a put) **but you also *buy* cheaper far-out options
as protection** — a strangle with a seatbelt. "Put-skew" = the put side is sold richer, because
downside insurance is always in higher demand.

**Why it made less than the strangle even in calm (+19.9 vs +25.5).** The seatbelt isn't free — you
spend part of your premium buying it, so you net less (~3.4% vs ~5%). Less premium in = less profit.

**Why it fell harder to +7.4%.** The trade-off: the seatbelt caps a crash at ~−9% instead of the
strangle's ~−45% (great) — **but you pay for it on *every* trade, forever.** Its margin is thin to
begin with, so when the fuller sample adds more losing/marginal months, that constant protection
cost eats a bigger share of a smaller pie. **Safer in a crash, but the safety is a permanent drag.**

---

## 3. Symmetric condor 20Δ · +6.3% → 0.0%

**What it is.** Like the put-skew condor, but sells **even further out** (20Δ) and symmetrically. The
smallest premium of any seller here (~2%), and it *still* buys protective wings.

**Why only +6.3% (calm).** It's collecting almost nothing. It wins often, but each win is tiny.

**Why it landed on exactly 0.0%.** The **marginal case.** Its premium is so thin that once real
losing months are included, the small wins and small losses cancel out — the edge lands on precisely
zero. **When your edge is razor-thin, any real-world losses erase it entirely.**

---

## 4. Short straddle ATM · −48.1% → −8.7%  *(the weird one)*

**What it is.** Sell a put AND a call **right at the current price.** ATM options are the most
valuable, so you collect a *huge* premium (~13%). But the safe band is **narrow (±12%)** and ATM
options swing violently in value with even small price moves.

**Why it LOST −48% even without crashes.** This lost money in the *calm* window, which looks
impossible. The culprit is the auto-stop: it exits at −200%-of-premium (≈ −25%). Because the position
swings so hard intra-month, ordinary wiggles kept triggering that stop — it got stopped out on
**29% of trades** (vs 8% for the strangle), each a −24% hit. In the small calm sample, a run of these
stop-outs dominated → −48%.

**Why it *improved* to −8.7% with more data.** Counterintuitive but important: the −48% was mostly
**small-sample bad luck** — a few unlucky stop sequences in a tiny sample. With more data its true
behaviour showed through: roughly break-even, slightly negative. **The lesson: with few trades, even
the *sign* of a result can be noise.** The calm window over-punished this one as much as it
over-rewarded the strangle.

---

## 5. LONG straddle ATM · −43.8% → −62.3%  *(the sanity check)*

**What it is.** The **opposite** bet, and the deliberate control. Instead of *selling* insurance you
**buy** it — a put and a call at the current price. You *pay* ~13% up front and profit only on a
*big* move in either direction.

**Why −43.8% (calm).** In a calm market prices didn't move enough to pay off your expensive
insurance, so it kept expiring worthless. You paid the premium over and over and collected nothing.

**Why it got even WORSE with crashes (−62.3%).** You'd expect a "bet on chaos" to love crashes — but
it's the mirror of the sellers, and it exists to prove one thing: **the insurance premium is real and
belongs to the *seller*.** Buying insurance is a structural loser — crypto, even *with* crashes,
doesn't move enough, often enough, to pay for owning insurance all the time. More data just piles on
more bleed. **The buyer reliably loses — the strongest possible proof the sellers' edge is genuine.**

---

## The three big takeaways

1. **The winners shrank because crashes are the losses they'd been hiding from.** The strangle and
   condors were cut roughly in half — that missing chunk *was* the crash risk, finally made visible.
2. **The ATM straddle proves small samples can flip even the sign.** −48% → −8.7% wasn't a real
   improvement; the original number was noise from too few trades.
3. **The long straddle getting worse proves the edge is real and on the seller's side.** The buyer of
   insurance loses steadily — which is exactly why *selling* it has a genuine (if small and dangerous)
   edge.

**The unifying thread — an iron trade-off between premium and safety:**

| If you sell… | You collect… | And in a crash you… |
|---|---|---|
| far out of the money (strangle) | a modest premium | lose big (~−45%) but rarely |
| at the money (straddle) | a fat premium | get stopped out constantly |
| with a seatbelt (condor) | a thin premium | are capped (~−9%) but pay for it every trade |

**No structure is both juicy and safe.** That isn't a flaw in the strategies — it's the market
pricing risk correctly. The premium you collect is *exactly* compensation for the tail you're
exposed to; buy protection and you hand that compensation back. There is no free lunch in the table
above, and that is the honest finding.

---

---

## "Why not just sell insurance only when conditions are right?"

The most natural follow-up: we found a real pattern — **insurance pays best when it's expensive**
(right after a scare, when everyone overpays for protection). So why not sit out the calm months and
only sell into the fat-premium ones? Three walls, and the third is specific to options and decisive.

**Wall 1 — you only see the weather in the rear-view mirror.** "Sell when it's expensive" needs you
to *know* it's expensive now — but you only measure that *after* the spike. By the time the signal
fires, the best moment has usually passed. You're always a step late.

**Wall 2 — the detector is itself a coin-flip, and we measured it.** Any rule that says "act now"
also fires false alarms, and those cost money. This isn't hypothetical: a **regime throttle** bolted
onto the Drawdown Shield made it *worse* ("net timing drag", Part II §2.2 of the research), and the
**bandit allocator** that tilts toward what's working lately **could not beat equal-weight**
out-of-sample (§2.4). Every attempt to time *when* lost to not timing at all.

**Wall 3 (the options-specific killer) — the "good" condition IS the danger.** Insurance gets
expensive *precisely because* the market smells danger. So the signal that says "premiums are fat,
sell!" is the **same** signal that says "a crash may be brewing." A rule of "only sell when it's
expensive" can walk you straight into **selling hurricane insurance the week the hurricane forms.**
The condition you wait for and the condition that blows you up are nearly identical.

There is a subtler version that *does* help — sell **after** the panic (once fear is priced in and
calming), not **into** the falling knife. But distinguishing "storm passing" from "storm starting"
in real time is Wall 1 again, and we only had ~15–20 such trades — nowhere near enough to trust.

**One-sentence version:** *"just do it when conditions are right" fails because knowing the
conditions in advance is the actual unsolved problem — and for insurance-selling specifically, the
conditions that pay best are dangerously close to the conditions that wipe you out.* This is the same
wall the entire research program keeps hitting, and it's why the only reliable edge is small and
defensive.

---

_Numbers reproduced from `cargo run --release --bin options_offline_verdict`; mechanics
(premiums, stop-out rates, profit-zone widths) from that binary's per-structure diagnostics.
See `OPTIONS_CRASH_INCLUSIVE_RETEST_2026-07-23.md` for the stress ladder and tail statistics._
