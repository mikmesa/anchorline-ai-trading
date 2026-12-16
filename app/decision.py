"""Pure decision gates shared by the live engine and the evaluation harness.

analysis_gate(): early rejection after classification (noise, ticker, source, direction, freshness).
score_and_gate(): explainable score + eligibility thresholds + priced-in check (before the risk engine).
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .classifier import Classification
from .risk import QuoteState
from .runtime_config import PilotConfig
from .scoring import freshness_score, liquidity_score, total_score


def analysis_gate(c: Classification, *, source_type: str, source_credibility: float, ticker: str | None,
                  tickers_mentioned: list[str], age_min: float | None, cfg: PilotConfig) -> tuple[str, str | None]:
    """Returns (status, reason). status ∈ analysed | rejected | bearish_signal."""
    reason = None
    if source_type == "macro":
        reason = "Macro announcement recorded as context; no single-stock mapping and ETFs are not permitted"
    elif c.noise_reason:
        reason = c.noise_reason
    elif not ticker:
        reason = "No single unambiguous ticker resolved" if tickers_mentioned else "No ticker identified"
    elif source_type == "unverified":
        reason = "Unverified source cannot independently trigger a trade"
    elif source_credibility < cfg.min_source_credibility:
        reason = f"Source credibility {source_credibility:.0f} below minimum {cfg.min_source_credibility:.0f}"
    elif c.sentiment == "neutral":
        reason = "No clear directional interpretation (neutral/unclear)"
    elif age_min is None:
        reason = "No original publication timestamp — freshness cannot be verified"
    elif age_min > cfg.max_event_age_minutes:
        reason = f"Stale: published {age_min:.0f} min ago (max {cfg.max_event_age_minutes})"
    elif age_min < -5:
        reason = "Publication timestamp is in the future — untrusted"
    elif c.sentiment == "bearish":
        reason = "Bearish event: long-only strategy does not open positions (used as an exit signal for holdings)"
    if reason is None:
        return "analysed", None
    if c.sentiment == "bearish" and ticker and not c.noise_reason and source_type != "macro":
        return "bearish_signal", reason
    return "rejected", reason


@dataclass
class GateResult:
    total: float
    breakdown: dict
    priced_in: str
    reasons: list[str] = field(default_factory=list)

    @property
    def eligible(self) -> bool:
        return not self.reasons


def score_and_gate(*, source_credibility: float, materiality: float, clarity: float, confidence: float,
                   counterarguments: list[str], age_min: float, quote: QuoteState | None, corroboration: float,
                   contradictions: list[str], cfg: PilotConfig, learning_adjustment: float = 0.0,
                   learning_note: str = "") -> GateResult:
    spread = 0.0
    if quote and quote.bid > 0 and quote.ask > 0:
        spread = (quote.ask - quote.bid) / ((quote.ask + quote.bid) / 2) * 100
    liq = liquidity_score(quote.avg_dollar_volume if quote else 0, cfg.min_avg_dollar_volume, spread, cfg.max_spread_pct)
    adj_mat = max(0.0, min(100.0, materiality + learning_adjustment))
    total, breakdown = total_score({
        "source_reliability": source_credibility, "event_materiality": adj_mat, "directional_clarity": clarity,
        "news_freshness": freshness_score(age_min, cfg.max_event_age_minutes), "market_liquidity": liq,
        "independent_corroboration": max(corroboration, 0)})
    breakdown["materiality"] = materiality
    breakdown["clarity"] = clarity
    breakdown["learning_adjustment"] = {"value": round(learning_adjustment, 2), "note": learning_note}
    reasons: list[str] = []
    priced = "not assessable (no prior close)"
    if quote and quote.prev_close and quote.bid > 0:
        mid = (quote.bid + quote.ask) / 2
        move = (mid - quote.prev_close) / quote.prev_close * 100
        if move >= cfg.max_priced_in_move_pct:
            priced = f"Likely priced in: already {move:+.1f}% vs prior close"
            reasons.append(priced + f" (limit {cfg.max_priced_in_move_pct}%)")
        elif move <= -cfg.max_adverse_move_pct:
            priced = f"Market reaction contradicts bullish reading ({move:+.1f}%)"
            reasons.append(priced)
        else:
            priced = f"Partially reflected: {move:+.1f}% vs prior close"
    if contradictions:
        reasons.append("Material contradictory information: " + contradictions[0])
    if any("Contradictory" in c or "disagreed" in c for c in counterarguments):
        reasons.append("Contradictory evidence in analysis")
    if total < cfg.min_trade_score:
        reasons.append(f"Score {total:.1f} below threshold {cfg.min_trade_score}")
    if source_credibility < cfg.min_source_credibility:
        reasons.append(f"Source credibility {source_credibility:.0f} below {cfg.min_source_credibility}")
    if confidence < cfg.min_confidence:
        reasons.append(f"Confidence {confidence:.0f} below {cfg.min_confidence}")
    if clarity < 60:
        reasons.append(f"Directional clarity {clarity:.0f} below 60")
    return GateResult(total, breakdown, priced, reasons)
