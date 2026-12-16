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

from datetime import timedelta

from sqlalchemy import select
from sqlalchemy.orm import Session

from .db import CredibilityHistory, LearningRecord, NewsEvent, NewsSource, Trade, as_utc, utcnow

# Category-level learning (RETRIEVE → APPLY): bounded materiality adjustment from past outcomes.
CATEGORY_PRIOR_K = 6.0          # pseudo-observations at 50% accuracy
CATEGORY_MAX_ADJ = 10.0         # max ± materiality points
PRIMARY_TYPES = ("regulatory", "official")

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
    capture_learning_record(s, trade, verdict)
    trade.learning_applied = True
    return updates


def _source_type(s: Session, sid: str) -> str:
    src = s.get(NewsSource, sid)
    return src.source_type if src else "unverified"


def capture_learning_record(s: Session, trade: Trade, verdict: str) -> LearningRecord:
    """SIGNAL → CAPTURE → STORE. Keeps factual, classification, directional, performance and market separate."""
    ev = s.get(NewsEvent, trade.event_id) if trade.event_id else None
    entry_t = as_utc(trade.entry_filled_at) or utcnow()
    exit_t = as_utc(trade.exit_filled_at) or utcnow()
    factual = "unknown"
    classification = "unconfirmed"
    if ev and ev.ticker:
        window = s.execute(select(NewsEvent).where(NewsEvent.ticker == ev.ticker).where(NewsEvent.id != ev.id)
                           .where(NewsEvent.published_at >= as_utc(ev.published_at) - timedelta(hours=24))
                           .where(NewsEvent.published_at <= exit_t)).scalars().all()
        primary_opposite = [o for o in window if _source_type(s, o.source_id) in PRIMARY_TYPES
                            and o.sentiment not in ("neutral", ev.sentiment) and as_utc(o.published_at) > entry_t]
        factual = "contradicted" if primary_opposite else "not_disputed"
        confirmed = _source_type(s, ev.source_id) in PRIMARY_TYPES or any(
            _source_type(s, o.source_id) in PRIMARY_TYPES and o.category == ev.category for o in window)
        classification = "confirmed_by_primary" if confirmed else "unconfirmed"
    bench_ret = ((trade.benchmark_exit / trade.benchmark_entry - 1) * 100
                 if trade.benchmark_entry and trade.benchmark_exit else None)
    market = ("unknown" if bench_ret is None else "up" if bench_ret > 0.25 else "down" if bench_ret < -0.25 else "flat")
    perf = "win" if (trade.realized_pnl or 0) > 0 else "loss" if (trade.realized_pnl or 0) < 0 else "flat"
    signal = ("as_expected" if verdict == "correct" and perf == "win" else
              "direction_right_trade_lost" if verdict == "correct" else
              "market_carried_trade" if verdict != "correct" and perf == "win" else
              "direction_wrong" if verdict == "incorrect" else "no_meaningful_difference")
    lessons = {
        "as_expected": "Event interpretation and trade outcome both matched expectations.",
        "direction_right_trade_lost": "Stock beat the market but the trade lost money: a market-wide move, not a source "
                                      "failure. Source credibility is not penalised.",
        "market_carried_trade": "Trade made money mainly because the market rose; interpretation not confirmed. "
                                "Source credibility is not rewarded.",
        "direction_wrong": "Stock underperformed the market after a bullish reading: interpretation was wrong for this "
                           "event type. Category weight is reduced for future decisions.",
        "no_meaningful_difference": "Outcome within the neutral band; no learning signal.",
    }
    rec = LearningRecord(
        trade_id=trade.id, event_id=trade.event_id, symbol=trade.symbol, source_ids=trade.source_ids or [],
        category=trade.event_category, tags=[t for t in [trade.event_category, *(trade.source_ids or []), signal] if t],
        act={"decision": "buy", "score": trade.score_at_entry, "confidence": trade.confidence_at_entry,
             "qty": trade.entry_qty, "entry": trade.entry_avg_price, "exit": trade.exit_avg_price,
             "exit_reason": trade.exit_reason},
        expected={"direction": "up_vs_market", "source_credibility": trade.source_credibility_at_entry},
        actual={"return_pct": trade.return_pct, "excess_vs_spy_pct": trade.excess_return_pct,
                "spy_return_pct": bench_ret, "holding_hours": round((exit_t - entry_t).total_seconds() / 3600, 2)},
        signal=signal, source_factual_accuracy=factual, classification_accuracy=classification,
        directional_accuracy=verdict, trade_performance=perf, market_condition=market, lesson=lessons[signal])
    s.add(rec)
    return rec


def retrieve_adjustment(s: Session, category: str | None, source_id: str | None) -> tuple[float, str]:
    """RETRIEVE past learning for this event category and APPLY a bounded materiality adjustment.
    Hard risk limits and pilot rules are never touched by learning."""
    if not category:
        return 0.0, ""
    recs = s.execute(select(LearningRecord).where(LearningRecord.category == category)).scalars().all()
    scored = [r for r in recs if r.directional_accuracy in ("correct", "incorrect")]
    if not scored:
        return 0.0, ""
    correct = sum(1 for r in scored if r.directional_accuracy == "correct")
    est = (0.5 * CATEGORY_PRIOR_K + correct) / (CATEGORY_PRIOR_K + len(scored))
    adj = max(-CATEGORY_MAX_ADJ, min(CATEGORY_MAX_ADJ, (est - 0.5) * 2 * CATEGORY_MAX_ADJ))
    return round(adj, 2), (f"'{category}' events were directionally correct {correct}/{len(scored)} times "
                           f"(smoothed {est:.0%}) → materiality {adj:+.1f} pts")
