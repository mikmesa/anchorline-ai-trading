"""Bounded source-credibility learning.

Bayesian-style reliability estimate with a strong prior:
    credibility = (initial * K + 100 * correct + 50 * neutral) / (K + correct + incorrect + neutral)
K = 20 pseudo-observations, and any single update is additionally capped at ±3 points.

"Correct" is judged on the MARKET-ADJUSTED (excess vs SPY) return so a source is not punished for a
broad market sell-off. Outcomes within ±0.25% excess are neutral. Source factual accuracy is tracked
separately: a source is only marked factually inaccurate if the event was later contradicted/retracted,
which the system cannot verify automatically, so factual accuracy is recorded as "not disputed".
"""
from __future__ import annotations

from sqlalchemy.orm import Session

from .db import CredibilityHistory, NewsSource, Trade, utcnow

PRIOR_K = 20.0
MAX_STEP = 3.0
NEUTRAL_BAND_PCT = 0.25


def judge(trade: Trade) -> str:
    ex = trade.excess_return_pct if trade.excess_return_pct is not None else trade.return_pct
    if ex is None:
        return "unknown"
    if ex > NEUTRAL_BAND_PCT:
        return "correct"
    if ex < -NEUTRAL_BAND_PCT:
        return "incorrect"
    return "neutral"


def target_credibility(src: NewsSource) -> float:
    n = src.correct_interpretations + src.incorrect_interpretations + src.neutral_outcomes
    val = (src.initial_credibility * PRIOR_K + 100 * src.correct_interpretations + 50 * src.neutral_outcomes) / (PRIOR_K + n)
    return max(0.0, min(100.0, val))


def apply_learning(s: Session, trade: Trade) -> list[dict]:
    if trade.learning_applied or trade.status != "closed" or trade.is_external:
        return []
    verdict = judge(trade)
    trade.interpretation_correct = verdict
    updates = []
    for sid in trade.source_ids or []:
        src = s.get(NewsSource, sid)
        if src is None:
            continue
        prev = src.current_credibility
        src.trades_evaluated += 1
        src.sum_trade_return_pct += trade.return_pct or 0.0
        if verdict == "correct":
            src.correct_interpretations += 1
        elif verdict == "incorrect":
            src.incorrect_interpretations += 1
        elif verdict == "neutral":
            src.neutral_outcomes += 1
        tgt = target_credibility(src)
        new = max(0.0, min(100.0, prev + max(-MAX_STEP, min(MAX_STEP, tgt - prev))))
        src.current_credibility = round(new, 2)
        src.last_updated = utcnow()
        reason = (f"Trade {trade.id} {trade.symbol}: return {trade.return_pct:+.2f}%, excess vs SPY "
                  f"{(trade.excess_return_pct if trade.excess_return_pct is not None else float('nan')):+.2f}% → "
                  f"interpretation {verdict}. Factual accuracy: not disputed.")
        s.add(CredibilityHistory(source_id=sid, trade_id=trade.id, previous=prev, new=src.current_credibility, reason=reason))
        updates.append({"source": sid, "previous": prev, "new": src.current_credibility, "verdict": verdict})
    trade.learning_applied = True
    return updates
