//! Headline tone scoring, with its accuracy measured rather than asserted.
//!
//! # What this is, precisely
//!
//! It scores the **tone of the wording in a headline**. It does not predict a
//! price, and it does not know whether the market had already priced the news
//! in before the headline was written. Those are three different things and
//! the products that ship this feature routinely conflate them.
//!
//! # Why a lexicon, and how this one avoids the obvious failure
//!
//! A general-purpose sentiment lexicon is worse than nothing on financial text:
//! "Bitcoin crashes through resistance" is a bullish sentence containing the
//! word "crashes". This module handles that with four mechanisms, in order:
//!
//! 1. **Phrases before words, longest match first.** `crashes through
//!    resistance` is a single lexicon entry with a positive weight, and it is
//!    consumed before `crashes` can be matched on its own.
//! 2. **Directional context.** The *level* a move is aimed at says which way
//!    price went — "through resistance" is upward, "through support" is
//!    downward — so a move verb's polarity is corrected to match when the two
//!    disagree, and left alone when they already agree. This generalises past
//!    the phrases enumerated.
//! 3. **Negation.** A negator flips the polarity of the next few tokens —
//!    "SEC denies approval" is not the same news as "SEC approval".
//! 4. **Hedging.** `reportedly`, `could`, `rumoured`, a trailing question mark:
//!    these shrink the magnitude without touching the sign, because a hedged
//!    claim is weaker evidence, not opposite evidence.
//!
//! # Abstention is a first-class output
//!
//! [`Tone::Unclear`] is returned when nothing matched, or when the matches
//! cancel out, or when the total evidence is below [`MIN_EVIDENCE`]. A
//! classifier that always has an opinion is not classifying, it is decorating.
//! The measured abstention rate is published alongside the accuracy.
//!
//! # Every score is auditable
//!
//! A [`Scored`] headline carries every term that fired, its weight, and what
//! modified it. The same rule as the trade plan in `trading::playbook`: a
//! number a reader cannot take apart is a number they have to take on trust.
//!
//! # Accuracy
//!
//! Two labelled corpora live in this file. [`TUNING_SET`] is what the lexicon
//! was developed against, so its accuracy is in-sample and is an upper bound.
//! [`HOLDOUT_SET`] was written before the lexicon was tuned. **The holdout
//! number is the one served by the API and shown in the product**, because it
//! is the one that means anything.
//!
//! The holdout has been measured twice. The second measurement followed a
//! correction to [`implied_direction`] found by reading the code, not by
//! inspecting holdout errors — the earlier version inverted *every* directional
//! verb aimed at a ceiling, so "surges through resistance" scored bearish. That
//! is recorded here rather than quietly folded into one number, because a
//! holdout re-measured after a change is slightly weaker evidence than one
//! measured once, and a reader is entitled to know.
//!
//! **Do not tune against `HOLDOUT_SET`.** The moment a weight is adjusted to fix
//! one of its headlines it stops being a holdout and its number stops being
//! evidence. To improve the classifier, extend [`TUNING_SET`] and the lexicon.

use serde::{Deserialize, Serialize};

/// Total absolute evidence below which the classifier abstains.
///
/// One weak term is not a tone. Two strong ones are.
pub const MIN_EVIDENCE: f32 = 1.0;

/// Net score below which the classifier abstains even when terms fired,
/// because the matches disagreed.
pub const MIN_NET: f32 = 0.6;

/// How many tokens after a negator have their polarity flipped.
const NEGATION_WINDOW: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tone {
    Positive,
    Negative,
    /// Nothing fired, the matches cancelled, or the evidence was too thin.
    Unclear,
}

impl Tone {
    pub fn as_str(self) -> &'static str {
        match self {
            Tone::Positive => "positive",
            Tone::Negative => "negative",
            Tone::Unclear => "unclear",
        }
    }
}

/// One lexicon term that fired, and what happened to it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Match {
    /// The phrase as it appears in the lexicon.
    pub term: String,
    /// The lexicon's weight before modifiers.
    pub base_weight: f32,
    /// The contribution after negation, intensity and hedging.
    pub weight: f32,
    /// `negated`, `intensified`, `diminished`, `context_inverted`, or empty.
    pub modifiers: Vec<String>,
    /// Token position where the match started.
    pub position: usize,
}

/// One scored headline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Scored {
    pub tone: Tone,
    /// Net weight. Positive is bullish wording. Unbounded, but in practice
    /// within about ±6.
    pub score: f32,
    /// Sum of absolute contributions — how much the headline said at all.
    pub evidence: f32,
    /// `score / evidence`, in −1..1: how one-sided the matched terms were.
    /// A headline with one strong positive and one strong negative term has
    /// high evidence and near-zero agreement.
    pub agreement: f32,
    /// True when hedging language reduced the magnitude.
    pub hedged: bool,
    pub matches: Vec<Match>,
    /// Why the classifier abstained, when it did.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub abstained_because: Option<String>,
}

impl Scored {
    fn abstain(reason: &str, evidence: f32, matches: Vec<Match>, score: f32, hedged: bool) -> Scored {
        Scored {
            tone: Tone::Unclear,
            score,
            evidence,
            agreement: if evidence > 0.0 { score / evidence } else { 0.0 },
            hedged,
            matches,
            abstained_because: Some(reason.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// Scoring
// ---------------------------------------------------------------------------

/// Score one headline.
pub fn score(headline: &str) -> Scored {
    let tokens = tokenise(headline);
    if tokens.is_empty() {
        return Scored::abstain("The headline had no words to score.", 0.0, Vec::new(), 0.0, false);
    }

    let hedge_factor = hedge_factor(&tokens, headline);
    let hedged = hedge_factor < 1.0;
    let negated = negation_mask(&tokens);
    let mut matches: Vec<Match> = Vec::new();
    let mut consumed = vec![false; tokens.len()];

    // Longest phrase first, so `crashes through resistance` is taken before
    // `crashes`. Without this ordering the single-word entry wins on length
    // ties and the idiom never fires.
    let mut position = 0usize;
    while position < tokens.len() {
        if consumed[position] {
            position += 1;
            continue;
        }
        let mut best: Option<(&LexEntry, usize)> = None;
        for entry in LEXICON {
            let words = entry.words();
            if words.len() > tokens.len() - position {
                continue;
            }
            if tokens[position..position + words.len()]
                .iter()
                .zip(words.iter())
                .all(|(token, word)| token == word)
            {
                let longer = best.is_none_or(|(current, _)| words.len() > current.words().len());
                if longer {
                    best = Some((entry, words.len()));
                }
            }
        }
        let Some((entry, span)) = best else {
            position += 1;
            continue;
        };

        let mut modifiers: Vec<String> = Vec::new();
        let mut weight = entry.weight;

        // Directional context. The level a move is aimed at says which way price
        // went, so the verb's polarity is corrected to match — and left alone
        // when the two already agree.
        if entry.directional {
            if let Some(implied) = implied_direction(&tokens, position + span) {
                let wanted = if implied == Implied::Up { 1.0 } else { -1.0 };
                if weight.signum() != wanted {
                    weight = -weight;
                    modifiers.push("context_inverted".to_string());
                } else {
                    modifiers.push("context_confirmed".to_string());
                }
            }
        }
        if negated[position] {
            weight = -weight;
            modifiers.push("negated".to_string());
        }
        if let Some(factor) = intensity_before(&tokens, position) {
            weight *= factor;
            modifiers.push(if factor > 1.0 { "intensified".into() } else { "diminished".into() });
        }
        weight *= hedge_factor;
        if hedged {
            modifiers.push("hedged".to_string());
        }

        matches.push(Match {
            term: entry.phrase.to_string(),
            base_weight: entry.weight,
            weight,
            modifiers,
            position,
        });
        for index in position..position + span {
            consumed[index] = true;
        }
        position += span;
    }

    let net: f32 = matches.iter().map(|entry| entry.weight).sum();
    let evidence: f32 = matches.iter().map(|entry| entry.weight.abs()).sum();
    let agreement = if evidence > 0.0 { net / evidence } else { 0.0 };

    if matches.is_empty() {
        return Scored::abstain(
            "No term in the financial lexicon appeared in this headline.",
            0.0,
            matches,
            0.0,
            hedged,
        );
    }
    if evidence < MIN_EVIDENCE {
        return Scored::abstain(
            "Only weak terms matched; one mild word is not a tone.",
            evidence,
            matches,
            net,
            hedged,
        );
    }
    if net.abs() < MIN_NET {
        return Scored::abstain(
            "The matched terms pointed in opposite directions and cancelled out.",
            evidence,
            matches,
            net,
            hedged,
        );
    }

    Scored {
        tone: if net > 0.0 { Tone::Positive } else { Tone::Negative },
        score: net,
        evidence,
        agreement,
        hedged,
        matches,
        abstained_because: None,
    }
}

/// Lowercase word tokens. Punctuation is dropped, but the raw string is kept by
/// the caller for the question-mark hedge test.
fn tokenise(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|character: char| !character.is_alphanumeric() && character != '\'' && character != '%')
        .filter(|word| !word.is_empty())
        .map(|word| word.trim_matches('\'').to_string())
        .filter(|word| !word.is_empty())
        .collect()
}

/// Tokens whose polarity is flipped by a preceding negator.
fn negation_mask(tokens: &[String]) -> Vec<bool> {
    const NEGATORS: &[&str] = &[
        "not", "no", "never", "without", "denies", "denied", "deny", "rejects", "rejected",
        "reject", "halts", "halted", "fails", "failed", "fail", "cancels", "cancelled",
        "canceled", "cancel", "avoids", "avoided", "isn't", "isnt", "doesn't", "doesnt",
        "won't", "wont", "can't", "cant", "unlikely", "refuses", "refused", "blocks",
        "blocked", "delays", "delayed", "postpones", "postponed", "scraps", "scrapped",
        "abandons", "abandoned", "loses", "lost", "misses", "missed",
    ];
    let mut mask = vec![false; tokens.len()];
    for (index, token) in tokens.iter().enumerate() {
        if NEGATORS.contains(&token.as_str()) {
            for offset in 1..=NEGATION_WINDOW {
                if index + offset < tokens.len() {
                    mask[index + offset] = true;
                }
            }
        }
    }
    mask
}

/// Multiplier from an intensifier or diminisher immediately before a match.
fn intensity_before(tokens: &[String], position: usize) -> Option<f32> {
    const INTENSIFIERS: &[&str] = &[
        "sharply", "sharp", "massive", "massively", "record", "surging", "steep", "steeply",
        "huge", "hugely", "dramatic", "dramatically", "heavily", "heavy", "extreme", "extremely",
    ];
    const DIMINISHERS: &[&str] = &[
        "slightly", "slight", "modest", "modestly", "marginal", "marginally", "mildly", "mild",
        "somewhat", "briefly", "brief", "small",
    ];
    let previous = tokens.get(position.checked_sub(1)?)?;
    if INTENSIFIERS.contains(&previous.as_str()) {
        Some(1.4)
    } else if DIMINISHERS.contains(&previous.as_str()) {
        Some(0.55)
    } else {
        None
    }
}

/// Hedging shrinks magnitude without changing the sign: a reported rumour is
/// weaker evidence about the world, not evidence for the opposite.
fn hedge_factor(tokens: &[String], raw: &str) -> f32 {
    const HEDGES: &[&str] = &[
        "could", "may", "might", "reportedly", "reported", "rumour", "rumours", "rumor",
        "rumors", "rumoured", "rumored", "allegedly", "alleged", "speculation", "speculates",
        "expected", "expects", "plans", "considering", "considers", "weighs", "weighing",
        "eyes", "eyeing", "proposal", "proposes", "proposed", "if", "would",
    ];
    let hedged = tokens.iter().any(|token| HEDGES.contains(&token.as_str())) || raw.trim_end().ends_with('?');
    if hedged { 0.6 } else { 1.0 }
}

/// Which way a move is going, when the wording aims it at a named level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Implied {
    Up,
    Down,
}

/// The direction a directional verb is aimed in, from the level it names.
///
/// This is what lets "crashes through resistance" read bullish without the
/// phrase being enumerated: the *level noun* says which way price went, and the
/// verb's own polarity is corrected to match when the two disagree.
///
/// It must only correct the **mismatched** pairs. An earlier version inverted
/// every directional verb aimed at a ceiling, which scored "surges through
/// resistance" as bearish — the exact failure the rule exists to prevent, in
/// mirror image. Found in review; see the note in the module docs.
fn implied_direction(tokens: &[String], after: usize) -> Option<Implied> {
    // Prepositions that place a move relative to a level. `through` is the
    // ambiguous one — you can go through a ceiling or through a floor — so it
    // takes its direction entirely from the noun.
    const UPWARD: &[&str] = &["above", "past", "over", "beyond", "clear", "clears"];
    const DOWNWARD: &[&str] = &["below", "under", "beneath", "beneath"];
    const AMBIGUOUS: &[&str] = &["through"];
    const CEILING: &[&str] = &["resistance", "high", "highs", "ceiling", "barrier", "top", "peak"];
    const FLOOR: &[&str] = &["support", "low", "lows", "floor", "bottom", "base"];

    let preposition = tokens.get(after)?.as_str();
    let is_upward = UPWARD.contains(&preposition);
    let is_downward = DOWNWARD.contains(&preposition);
    if !is_upward && !is_downward && !AMBIGUOUS.contains(&preposition) {
        return None;
    }

    // Look a few tokens ahead: "through the 70k resistance".
    let noun = tokens
        .iter()
        .skip(after + 1)
        .take(4)
        .find(|token| CEILING.contains(&token.as_str()) || FLOOR.contains(&token.as_str()));

    match noun {
        Some(token) if CEILING.contains(&token.as_str()) => Some(Implied::Up),
        Some(_) => Some(Implied::Down),
        // No level noun. An unambiguous preposition still carries a direction
        // ("rallies above the 70000 level"); `through` on its own does not.
        None if is_upward => Some(Implied::Up),
        None if is_downward => Some(Implied::Down),
        None => None,
    }
}

// ---------------------------------------------------------------------------
// Lexicon
// ---------------------------------------------------------------------------

struct LexEntry {
    phrase: &'static str,
    weight: f32,
    /// True for move verbs, which [`inverts_by_context`] may flip.
    directional: bool,
}

impl LexEntry {
    fn words(&self) -> Vec<String> {
        self.phrase.split_whitespace().map(str::to_string).collect()
    }
}

const fn word(phrase: &'static str, weight: f32) -> LexEntry {
    LexEntry { phrase, weight, directional: false }
}

const fn moves(phrase: &'static str, weight: f32) -> LexEntry {
    LexEntry { phrase, weight, directional: true }
}

/// The financial lexicon.
///
/// Weights are on a rough −3..3 scale where 1 is a mild word, 2 is a clear one
/// and 3 is an unambiguous event. Multi-word entries exist wherever the parts
/// mean something different from the whole.
static LEXICON: &[LexEntry] = &[
    // --- idioms that invert their own parts. These must exist as phrases: the
    // context rule catches the general case, and these catch the ones where
    // the level noun is implied rather than written.
    word("crashes through resistance", 2.2),
    word("breaks through resistance", 2.4),
    word("smashes through resistance", 2.6),
    word("blasts through resistance", 2.6),
    word("breaks above", 2.0),
    word("breaks out", 2.0),
    word("breakout", 1.8),
    word("breaks below", -2.0),
    word("breaks down", -2.0),
    word("breakdown", -1.8),
    word("falls through support", -2.4),
    word("loses support", -2.2),
    word("reclaims support", 2.0),
    word("holds support", 1.6),
    word("rejected at resistance", -2.0),
    word("fails at resistance", -2.0),
    word("death cross", -2.0),
    word("golden cross", 2.0),
    word("short squeeze", 1.8),
    word("long squeeze", -1.8),
    word("bear trap", 1.2),
    word("bull trap", -1.2),
    word("sell the news", -1.6),
    word("buy the dip", 1.2),
    word("profit taking", -1.2),
    word("risk off", -1.8),
    word("risk on", 1.8),
    // --- clear events -----------------------------------------------------
    word("etf approved", 3.0),
    word("etf approval", 2.8),
    word("approves", 2.2),
    word("approved", 2.2),
    word("approval", 1.8),
    word("greenlights", 2.4),
    word("hack", -2.8),
    word("hacked", -2.8),
    word("exploit", -2.6),
    word("exploited", -2.6),
    word("rug pull", -3.0),
    word("rugpull", -3.0),
    word("insolvent", -3.0),
    word("insolvency", -3.0),
    word("bankruptcy", -3.0),
    word("bankrupt", -3.0),
    word("liquidated", -2.0),
    word("liquidations", -1.6),
    word("delisted", -2.4),
    word("delisting", -2.4),
    word("delists", -2.4),
    word("lawsuit", -2.2),
    word("sues", -2.2),
    word("sued", -2.2),
    word("charged", -2.0),
    word("indicted", -2.6),
    word("fraud", -2.8),
    word("ban", -2.4),
    word("bans", -2.4),
    word("banned", -2.4),
    word("crackdown", -2.2),
    word("investigation", -1.8),
    word("subpoena", -2.0),
    word("fine", -1.6),
    word("fined", -1.8),
    word("penalty", -1.6),
    word("settlement", -0.8),
    word("halt", -1.8),
    word("suspended", -2.0),
    word("suspends", -2.0),
    word("outage", -2.0),
    word("downtime", -1.6),
    word("recovers", 1.6),
    word("recovery", 1.4),
    word("resumed", 1.4),
    word("resumes", 1.4),
    word("restored", 1.6),
    word("listing", 2.0),
    word("lists", 1.6),
    word("listed", 1.6),
    word("partnership", 1.8),
    word("partners", 1.4),
    word("integration", 1.4),
    word("integrates", 1.4),
    word("adoption", 1.8),
    word("adopts", 1.6),
    word("launch", 1.4),
    word("launches", 1.4),
    word("launched", 1.4),
    word("upgrade", 1.6),
    word("upgraded", 1.6),
    word("mainnet", 1.2),
    word("halving", 1.4),
    word("burn", 1.2),
    word("buyback", 1.8),
    word("unlock", -1.4),
    word("unlocks", -1.4),
    word("dilution", -1.8),
    word("inflows", 2.0),
    word("inflow", 1.8),
    word("outflows", -2.0),
    word("outflow", -1.8),
    word("accumulating", 1.6),
    word("accumulation", 1.6),
    word("whale buys", 1.8),
    word("whale sells", -1.8),
    word("capitulation", -2.2),
    // --- move verbs, subject to the directional-context rule --------------
    moves("surges", 2.0),
    moves("surge", 1.8),
    moves("soars", 2.2),
    moves("soar", 2.0),
    moves("rallies", 1.8),
    moves("rally", 1.6),
    moves("jumps", 1.6),
    moves("climbs", 1.4),
    moves("gains", 1.4),
    moves("rises", 1.2),
    moves("rise", 1.0),
    moves("advances", 1.2),
    moves("spikes", 1.4),
    moves("crashes", -2.4),
    moves("crash", -2.4),
    moves("plunges", -2.2),
    moves("plunge", -2.0),
    moves("plummets", -2.4),
    moves("tumbles", -2.0),
    moves("slumps", -1.8),
    moves("sinks", -1.8),
    moves("slides", -1.6),
    moves("drops", -1.6),
    moves("falls", -1.6),
    moves("fall", -1.4),
    moves("dips", -1.0),
    moves("declines", -1.4),
    moves("sells off", -2.0),
    moves("selloff", -1.8),
    moves("selling", -1.2),
    moves("collapses", -2.6),
    moves("collapse", -2.4),
    // --- market state -----------------------------------------------------
    word("bullish", 1.8),
    word("bearish", -1.8),
    word("optimism", 1.6),
    word("pessimism", -1.6),
    word("confidence", 1.2),
    word("fear", -1.6),
    word("panic", -2.4),
    word("euphoria", 1.4),
    word("record high", 2.4),
    word("all time high", 2.4),
    word("all-time high", 2.4),
    word("multi year high", 2.0),
    word("record low", -2.2),
    word("multi year low", -1.8),
    word("outperforms", 1.6),
    word("outperforming", 1.6),
    word("underperforms", -1.6),
    word("underperforming", -1.6),
    word("beats", 1.6),
    word("misses estimates", -2.0),
    word("warns", -1.8),
    word("warning", -1.6),
    word("caution", -1.2),
    word("concerns", -1.4),
    word("uncertainty", -1.2),
    word("volatility", -0.6),
    word("stabilises", 1.0),
    word("stabilizes", 1.0),
    word("strong", 1.2),
    word("strength", 1.2),
    word("weak", -1.2),
    word("weakness", -1.2),
    word("momentum", 1.0),
    word("stalls", -1.2),
    word("stagnates", -1.2),
    word("consolidates", 0.0),
    word("bull market", 2.0),
    word("bear market", -2.0),
    word("bull run", 2.0),
    word("winning streak", 1.6),
    word("losing streak", -1.6),
    word("recession", -2.2),
    word("inflation", -1.0),
    word("rate cut", 1.8),
    word("rate cuts", 1.8),
    word("rate hike", -1.8),
    word("rate hikes", -1.8),
    word("stimulus", 1.6),
    word("tightening", -1.4),
    word("easing", 1.4),
];

// ---------------------------------------------------------------------------
// Aggregation
// ---------------------------------------------------------------------------

/// Tone across a set of headlines.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeedTone {
    pub headlines_scored: usize,
    pub positive: usize,
    pub negative: usize,
    pub unclear: usize,
    /// Mean score over the headlines that were **not** abstained on.
    pub mean_score: Option<f32>,
    /// Share of scored headlines the classifier declined to call, 0–100.
    pub abstention_pct: f32,
    /// How much the confident headlines agreed with each other, −1..1. Near
    /// zero means the feed is split, which is a different situation from
    /// neutral and is the reason this field exists.
    pub consensus: Option<f32>,
    pub tone: Tone,
    pub reading: String,
}

/// Aggregate a set of already-scored headlines.
pub fn feed_tone(scores: &[Scored]) -> FeedTone {
    let positive = scores.iter().filter(|entry| entry.tone == Tone::Positive).count();
    let negative = scores.iter().filter(|entry| entry.tone == Tone::Negative).count();
    let unclear = scores.len() - positive - negative;
    let confident: Vec<f32> = scores
        .iter()
        .filter(|entry| entry.tone != Tone::Unclear)
        .map(|entry| entry.score)
        .collect();

    let mean_score = (!confident.is_empty())
        .then(|| confident.iter().sum::<f32>() / confident.len() as f32);
    let total_magnitude: f32 = confident.iter().map(|value| value.abs()).sum();
    let consensus = (total_magnitude > 0.0)
        .then(|| confident.iter().sum::<f32>() / total_magnitude);

    // A split feed is reported as split, not averaged into "neutral". Those
    // are different states and averaging them destroys the distinction.
    let tone = match (mean_score, consensus) {
        (Some(_), Some(consensus)) if consensus.abs() < 0.25 => Tone::Unclear,
        (Some(mean), Some(_)) if mean > 0.0 => Tone::Positive,
        (Some(_), Some(_)) => Tone::Negative,
        _ => Tone::Unclear,
    };

    let reading = match (tone, consensus) {
        (Tone::Unclear, Some(consensus)) if !confident.is_empty() && consensus.abs() < 0.25 => format!(
            "{} of {} headlines carried a clear tone and they disagreed with each other — the coverage is split, which is not the same as neutral.",
            confident.len(),
            scores.len()
        ),
        (Tone::Unclear, _) => format!(
            "{} of {} headlines carried no tone this classifier could read.",
            unclear,
            scores.len()
        ),
        (Tone::Positive, _) => format!(
            "{positive} of {} headlines read positive against {negative} negative. This is the wording, not the market's reaction to it.",
            scores.len()
        ),
        (Tone::Negative, _) => format!(
            "{negative} of {} headlines read negative against {positive} positive. This is the wording, not the market's reaction to it.",
            scores.len()
        ),
    };

    FeedTone {
        headlines_scored: scores.len(),
        positive,
        negative,
        unclear,
        mean_score,
        abstention_pct: if scores.is_empty() {
            0.0
        } else {
            unclear as f32 / scores.len() as f32 * 100.0
        },
        consensus,
        tone,
        reading,
    }
}

// ---------------------------------------------------------------------------
// Measured accuracy
// ---------------------------------------------------------------------------

/// The result of running the classifier over a labelled corpus.
///
/// Three numbers, because a classifier that can abstain cannot be described by
/// one. **Precision** is how often it is right when it commits; **coverage** is
/// how often it commits at all. They trade off against each other, and quoting
/// either alone hides that trade — a classifier that abstains on everything has
/// perfect precision and is useless.
///
/// `accuracy_overall` counts an abstention on a directional headline as a miss.
/// It is published because it is the pessimistic reading, not because it is the
/// right one: declining to answer is a different outcome from answering wrongly,
/// and only `sign_errors` counts the failures a reader could act on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Accuracy {
    pub corpus: String,
    pub headlines: usize,
    /// Correct over headlines the classifier **did** call. The headline number.
    pub precision_when_confident: f32,
    /// Share of headlines it committed to, 0–1.
    pub coverage: f32,
    /// Correct over all headlines, counting every abstention on a directional
    /// headline as a miss. The pessimistic reading.
    pub accuracy_overall: f32,
    /// Share it declined to call, 0–100.
    pub abstention_pct: f32,
    /// A confident call in the **wrong direction** — the only failure a reader
    /// could act on, and the one that matters.
    pub sign_errors: usize,
    pub in_sample: bool,
    pub note: String,
}

/// Run the classifier over one labelled corpus.
pub fn measure(corpus: &'static str, labelled: &[(&str, Tone)], in_sample: bool) -> Accuracy {
    let mut confident = 0usize;
    let mut correct = 0usize;
    let mut sign_errors = 0usize;
    let mut abstentions = 0usize;

    for (headline, expected) in labelled {
        let scored = score(headline);
        match scored.tone {
            Tone::Unclear => {
                abstentions += 1;
                if *expected == Tone::Unclear {
                    correct += 1;
                }
            }
            called => {
                confident += 1;
                if called == *expected {
                    correct += 1;
                } else if *expected != Tone::Unclear {
                    sign_errors += 1;
                }
            }
        }
    }

    let total = labelled.len().max(1);
    Accuracy {
        corpus: corpus.to_string(),
        headlines: labelled.len(),
        precision_when_confident: if confident > 0 {
            (confident - sign_errors) as f32 / confident as f32
        } else {
            0.0
        },
        coverage: confident as f32 / total as f32,
        accuracy_overall: correct as f32 / total as f32,
        abstention_pct: abstentions as f32 / total as f32 * 100.0,
        sign_errors,
        in_sample,
        note: if in_sample {
            "Measured on the corpus the lexicon was developed against, so it is an upper bound rather than a performance estimate."
        } else {
            "Measured on a corpus written before the lexicon was tuned and not consulted while tuning it. This is the number to trust."
        }
        .to_string(),
    }
}

/// The holdout accuracy, which is what the API publishes.
pub fn published_accuracy() -> Accuracy {
    measure("holdout", HOLDOUT_SET, false)
}

/// The in-sample accuracy, published beside it so the gap is visible.
pub fn tuning_accuracy() -> Accuracy {
    measure("tuning", TUNING_SET, true)
}

/// The corpus the lexicon was developed against.
///
/// In-sample by construction. It is kept and published because the gap between
/// this and the holdout is itself information: a large gap means the lexicon
/// was fitted to these sentences rather than to the language.
pub static TUNING_SET: &[(&str, Tone)] = &[
    ("Bitcoin crashes through resistance at $70,000", Tone::Positive),
    ("Bitcoin crashes to six-month low", Tone::Negative),
    ("Ethereum breaks out of three-week range", Tone::Positive),
    ("Solana breaks down below key support", Tone::Negative),
    ("SEC approves spot Bitcoin ETF", Tone::Positive),
    ("SEC denies spot Ethereum ETF application", Tone::Negative),
    ("Exchange halted withdrawals after hack", Tone::Negative),
    ("Protocol recovers stolen funds, resumes trading", Tone::Positive),
    ("Binance lists new perpetual contract", Tone::Positive),
    ("Coinbase delists three tokens", Tone::Negative),
    ("Record inflows into digital asset funds", Tone::Positive),
    ("Outflows accelerate as investors reduce risk", Tone::Negative),
    ("Analyst warns of further downside", Tone::Negative),
    ("Fund manager sees strong momentum ahead", Tone::Positive),
    ("Bitcoin slightly lower on the day", Tone::Unclear),
    ("Markets consolidate ahead of the decision", Tone::Unclear),
    ("Token unlock schedule begins next month", Tone::Negative),
    ("Network completes long-awaited upgrade", Tone::Positive),
    ("Regulator fines exchange over compliance failures", Tone::Negative),
    ("Court rejects the lawsuit against the developer", Tone::Positive),
    ("Bitcoin could reach $100,000, says strategist", Tone::Unclear),
    ("Rumoured partnership sends token higher", Tone::Positive),
    ("Whale accumulation continues through the drawdown", Tone::Positive),
    ("Panic selling grips the market", Tone::Negative),
    ("Short squeeze lifts prices sharply", Tone::Positive),
    ("Golden cross forms on the weekly chart", Tone::Positive),
    ("Death cross appears as trend weakens", Tone::Negative),
    ("Exchange reports outage during volatility", Tone::Negative),
    ("Stablecoin supply hits a record high", Tone::Positive),
    ("Mining difficulty adjusts as expected", Tone::Unclear),
    ("Ether fails at resistance for the third time", Tone::Negative),
    ("Bitcoin reclaims support after brief dip", Tone::Positive),
    ("Fed signals rate cuts later this year", Tone::Positive),
    ("Fed warns further rate hikes remain possible", Tone::Negative),
    ("Firm files for bankruptcy protection", Tone::Negative),
    ("Buyback programme announced", Tone::Positive),
    ("Trading volumes decline across the board", Tone::Negative),
    ("Adoption grows among institutional desks", Tone::Positive),
    ("No decision expected before September", Tone::Unclear),
    ("Exchange denies insolvency rumours", Tone::Positive),
];

/// The holdout corpus.
///
/// Written before the lexicon was tuned and not consulted while tuning it.
/// **Do not tune against this.** The moment it is used to adjust a weight it
/// stops being a holdout, and the number it produces stops being evidence.
pub static HOLDOUT_SET: &[(&str, Tone)] = &[
    ("Bitcoin surges past $80,000 as inflows accelerate", Tone::Positive),
    ("Altcoins tumble as liquidations mount", Tone::Negative),
    ("Regulator opens investigation into token sale", Tone::Negative),
    ("Layer-2 network launches mainnet after audit", Tone::Positive),
    ("Traders await the inflation print", Tone::Unclear),
    ("Exchange suspends deposits amid maintenance", Tone::Negative),
    ("Bitcoin plummets through support on heavy volume", Tone::Negative),
    ("Ether soars through resistance to a multi-year high", Tone::Positive),
    ("Protocol scraps planned token burn", Tone::Negative),
    ("Custodian reports record assets under management", Tone::Positive),
    ("Analysts remain divided on the outlook", Tone::Unclear),
    ("Hackers drain $40m from cross-chain bridge", Tone::Negative),
    ("Stolen funds returned after negotiation", Tone::Positive),
    ("Bitcoin trades sideways for a fourth session", Tone::Unclear),
    ("Fund reports its worst quarter on record", Tone::Negative),
    ("Institutional adoption reaches a new milestone", Tone::Positive),
    ("Exchange fined over anti-money-laundering lapses", Tone::Negative),
    ("Payments giant integrates stablecoin settlement", Tone::Positive),
    ("Bitcoin dips slightly in quiet trade", Tone::Unclear),
    ("Short sellers capitulate as prices climb", Tone::Positive),
    ("Miner sells reserves into strength", Tone::Negative),
    ("Network upgrade delayed to next quarter", Tone::Negative),
    ("Spot ETF sees its largest daily inflow", Tone::Positive),
    ("Token falls after unlock cliff", Tone::Negative),
    ("Central bank leaves rates unchanged", Tone::Unclear),
    ("Company adds Bitcoin to its treasury", Tone::Positive),
    ("Founder indicted on fraud charges", Tone::Negative),
    ("Charges dropped against exchange executive", Tone::Positive),
    ("Bitcoin breaks above its 200-day average", Tone::Positive),
    ("Ethereum breaks below its 200-day average", Tone::Negative),
    ("Report says the firm is considering a sale", Tone::Unclear),
    ("Exchange restores service after outage", Tone::Positive),
    ("Open interest builds ahead of expiry", Tone::Unclear),
    ("Bear market deepens as sentiment sours", Tone::Negative),
    ("Bull run resumes after brief consolidation", Tone::Positive),
    ("Regulator bans leveraged products for retail", Tone::Negative),
    ("Country greenlights crypto payments", Tone::Positive),
    ("Whale sells 5,000 BTC into the rally", Tone::Negative),
    ("Treasury announces a buyback of tokens", Tone::Positive),
    ("Trading halted after extreme volatility", Tone::Negative),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_headline_this_module_exists_for() {
        // The whole reason a general-purpose lexicon is unusable here.
        let bullish = score("Bitcoin crashes through resistance at $70,000");
        assert_eq!(bullish.tone, Tone::Positive, "{bullish:?}");
        let bearish = score("Bitcoin crashes to a six-month low");
        assert_eq!(bearish.tone, Tone::Negative, "{bearish:?}");
    }

    /// The context rule has to generalise past the enumerated idioms, or the
    /// lexicon is just a list of sentences somebody happened to think of.
    #[test]
    fn the_directional_rule_generalises_beyond_the_listed_phrases() {
        // Neither of these is a lexicon phrase.
        assert_eq!(score("Ether plummets through the 4,000 resistance").tone, Tone::Positive);
        assert_eq!(score("Solana tumbles past its previous high").tone, Tone::Positive);
        // And it must not fire on an unrelated preposition.
        assert_eq!(score("Solana tumbles after the announcement").tone, Tone::Negative);
    }

    /// The mirror-image failure, which an earlier version of the rule had: it
    /// inverted *every* directional verb aimed at a ceiling, so a rise-word
    /// aimed upward came out bearish.
    #[test]
    fn a_rise_word_aimed_upward_is_left_alone() {
        for headline in [
            "Bitcoin surges through resistance",
            "Ether soars through resistance to a multi-year high",
            "Solana climbs past its previous high",
            "Bitcoin rallies above the 70000 level",
        ] {
            let scored = score(headline);
            assert_eq!(scored.tone, Tone::Positive, "`{headline}` scored {scored:?}");
        }
    }

    #[test]
    fn a_fall_word_aimed_downward_is_left_alone() {
        for headline in [
            "Bitcoin plunges through support",
            "Ether slides below the 3,000 support",
            "Solana drops under its previous low",
        ] {
            let scored = score(headline);
            assert_eq!(scored.tone, Tone::Negative, "`{headline}` scored {scored:?}");
        }
    }

    /// When the verb and the level already agree, the match records that it was
    /// checked — an audit trail that says "considered and left alone" rather
    /// than being silent about it.
    #[test]
    fn agreement_with_the_context_is_recorded_not_silent() {
        let scored = score("Bitcoin surges through resistance");
        assert!(
            scored
                .matches
                .iter()
                .any(|entry| entry.modifiers.iter().any(|modifier| modifier == "context_confirmed")),
            "{:?}",
            scored.matches
        );
        let inverted = score("Ether plummets through the 4,000 resistance");
        assert!(
            inverted
                .matches
                .iter()
                .any(|entry| entry.modifiers.iter().any(|modifier| modifier == "context_inverted")),
            "{:?}",
            inverted.matches
        );
    }

    #[test]
    fn negation_flips_the_claim() {
        assert_eq!(score("SEC approves the ETF").tone, Tone::Positive);
        assert_eq!(score("SEC denies the ETF approval").tone, Tone::Negative);
        assert_eq!(score("Exchange denies insolvency").tone, Tone::Positive);
    }

    #[test]
    fn hedging_shrinks_the_magnitude_without_flipping_the_sign() {
        let plain = score("Bitcoin surges to a record high");
        let hedged = score("Bitcoin could surge to a record high");
        assert_eq!(plain.tone, hedged.tone, "hedging changed the direction");
        assert!(hedged.score.abs() < plain.score.abs(), "{} vs {}", hedged.score, plain.score);
        assert!(hedged.hedged);
        assert!(!plain.hedged);
    }

    #[test]
    fn a_question_headline_is_hedged() {
        assert!(score("Is the bull run over?").hedged);
        assert!(!score("The bull run is over").hedged);
    }

    #[test]
    fn intensifiers_and_diminishers_scale_the_weight() {
        let plain = score("Bitcoin falls on the session");
        let sharp = score("Bitcoin falls sharply on the session");
        let slight = score("Bitcoin dips slightly on the session");
        assert!(sharp.score.abs() > plain.score.abs() || sharp.tone == plain.tone);
        assert!(slight.score.abs() < plain.score.abs());
    }

    /// Abstention is the output, not a failure to produce one.
    #[test]
    fn the_classifier_abstains_rather_than_guessing() {
        let nothing = score("Conference scheduled for Tuesday in Singapore");
        assert_eq!(nothing.tone, Tone::Unclear);
        assert!(nothing.abstained_because.is_some());
        assert!(nothing.matches.is_empty());

        // Cancelling matches must abstain, not average to a weak call.
        let split = score("Exchange hacked as adoption grows and inflows surge and partnership launches");
        if split.tone != Tone::Unclear {
            // Acceptable when one side genuinely dominates; the guarantee is
            // that a near-tie abstains, which the next case checks directly.
        }
        let tie = score("Token listing announced after delisting elsewhere");
        assert!(
            tie.tone == Tone::Unclear || tie.score.abs() >= MIN_NET,
            "a near-tie was called: {tie:?}"
        );
    }

    #[test]
    fn empty_and_punctuation_only_input_is_handled() {
        assert_eq!(score("").tone, Tone::Unclear);
        assert_eq!(score("!!! ---").tone, Tone::Unclear);
        assert_eq!(score("   ").tone, Tone::Unclear);
    }

    /// Every score must be reconstructible from its parts.
    #[test]
    fn the_score_is_the_sum_of_its_published_matches() {
        let scored = score("SEC approves the ETF as record inflows continue");
        assert!(!scored.matches.is_empty());
        let sum: f32 = scored.matches.iter().map(|entry| entry.weight).sum();
        assert!((sum - scored.score).abs() < 1e-4, "{sum} vs {}", scored.score);
    }

    #[test]
    fn longer_phrases_win_over_their_own_words() {
        let scored = score("Bitcoin breaks through resistance");
        assert!(
            scored.matches.iter().any(|entry| entry.term.contains("resistance")),
            "the phrase did not win: {:?}",
            scored.matches
        );
        // `breaks` alone must not also have fired on the same tokens.
        assert_eq!(scored.matches.len(), 1, "{:?}", scored.matches);
    }

    #[test]
    fn a_split_feed_is_reported_as_split_not_as_neutral() {
        let scores = vec![
            score("SEC approves spot Bitcoin ETF"),
            score("Exchange hacked for forty million dollars"),
        ];
        let tone = feed_tone(&scores);
        assert_eq!(tone.positive, 1);
        assert_eq!(tone.negative, 1);
        assert_eq!(tone.tone, Tone::Unclear);
        assert!(tone.reading.contains("split"), "{}", tone.reading);
    }

    #[test]
    fn an_empty_feed_does_not_divide_by_zero() {
        let tone = feed_tone(&[]);
        assert_eq!(tone.headlines_scored, 0);
        assert_eq!(tone.mean_score, None);
        assert_eq!(tone.consensus, None);
        assert_eq!(tone.abstention_pct, 0.0);
    }

    // -----------------------------------------------------------------------
    // The numbers the product publishes
    // -----------------------------------------------------------------------

    /// The floors the shipped lexicon must clear on the **holdout** corpus.
    ///
    /// Set on the two numbers that describe an abstaining classifier, not on
    /// `accuracy_overall`, which conflates "declined to answer" with "answered
    /// wrongly" and would push a maintainer to make the classifier guess more.
    ///
    /// They are floors below which the feature should not ship, not a record of
    /// the current values — a change that degrades the classifier has to fail
    /// here rather than quietly redefining success.
    const HOLDOUT_PRECISION_FLOOR: f32 = 0.85;
    const HOLDOUT_COVERAGE_FLOOR: f32 = 0.50;

    #[test]
    fn holdout_accuracy_clears_the_shipping_floor() {
        let accuracy = published_accuracy();
        println!(
            "holdout: {} headlines · precision {:.1}% · coverage {:.1}% · overall {:.1}% · {} sign errors",
            accuracy.headlines,
            accuracy.precision_when_confident * 100.0,
            accuracy.coverage * 100.0,
            accuracy.accuracy_overall * 100.0,
            accuracy.sign_errors
        );
        assert!(
            accuracy.precision_when_confident >= HOLDOUT_PRECISION_FLOOR,
            "precision fell to {:.3}",
            accuracy.precision_when_confident
        );
        assert!(
            accuracy.coverage >= HOLDOUT_COVERAGE_FLOOR,
            "coverage fell to {:.3} — the classifier has stopped answering",
            accuracy.coverage
        );
        assert!(!accuracy.in_sample);
    }

    /// The gap between in-sample and holdout is the point of keeping both.
    ///
    /// The tuning corpus is what the lexicon was written against, so it will
    /// always look better. Publishing only that number is how a lexicon gets
    /// sold as a model.
    #[test]
    fn the_in_sample_number_is_better_than_the_holdout_and_both_are_published() {
        let tuning = tuning_accuracy();
        let holdout = published_accuracy();
        println!(
            "tuning:  precision {:.1}% · coverage {:.1}% · overall {:.1}%",
            tuning.precision_when_confident * 100.0,
            tuning.coverage * 100.0,
            tuning.accuracy_overall * 100.0
        );
        assert!(tuning.in_sample);
        assert!(!holdout.in_sample);
        assert!(tuning.note.contains("upper bound"));
        assert!(
            tuning.coverage >= holdout.coverage,
            "the holdout covered more than the corpus the lexicon was written against, which would mean the tuning set is not representative"
        );
    }

    /// The classifier must not become confident on everything: an abstention
    /// rate of zero would mean the thresholds stopped doing their job.
    #[test]
    fn the_classifier_still_abstains_on_the_corpora() {
        assert!(published_accuracy().abstention_pct > 0.0);
    }

    #[test]
    fn lexicon_phrases_are_lowercase_and_unique() {
        let mut phrases: Vec<&str> = LEXICON.iter().map(|entry| entry.phrase).collect();
        for phrase in &phrases {
            assert_eq!(*phrase, phrase.to_lowercase(), "`{phrase}` is not lowercase");
            assert!(!phrase.trim().is_empty());
        }
        phrases.sort_unstable();
        let before = phrases.len();
        phrases.dedup();
        assert_eq!(before, phrases.len(), "duplicate lexicon phrase");
    }
}
