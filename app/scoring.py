"""Explainable trade-scoring model. Weights sum to 100%."""
from __future__ import annotations

import math

WEIGHTS = {
    "source_reliability": 0.20,
    "event_materiality": 0.25,
    "directional_clarity": 0.20,
    "news_freshness": 0.15,
    "market_liquidity": 0.10,
    "independent_corroboration": 0.10,
}
assert abs(sum(WEIGHTS.values()) - 1.0) < 1e-9

METHODOLOGY = """Score = 20% source reliability (current learned credibility) + 25% event materiality (category rules)
+ 20% directional clarity (strength/consistency of the directional evidence) + 15% freshness (100 if ≤15 min old,
linear to 0 at the maximum event age) + 10% market/liquidity suitability (average daily dollar volume vs minimum,
penalised by spread) + 10% independent corroboration (40 = single source; 70 = a second, different source type;
100 = confirmed by a primary source such as an SEC filing or the company's own release). Syndicated copies of one
announcement never count as corroboration."""


def freshness_score(age_minutes: float, max_age_minutes: float) -> float:
    if age_minutes < 0:
        return 0.0   # publication timestamp in the future → untrusted
    if age_minutes <= 15:
        return 100.0
    if age_minutes >= max_age_minutes:
        return 0.0
    return round(100 * (1 - (age_minutes - 15) / (max_age_minutes - 15)), 1)


def liquidity_score(avg_dollar_volume: float, min_dollar_volume: float, spread_pct: float, max_spread_pct: float) -> float:
    if min_dollar_volume <= 0:
        base = 100.0
    else:
        ratio = avg_dollar_volume / min_dollar_volume
        if ratio < 1:
            return 0.0
        base = min(100.0, 60 + 40 * min(1.0, math.log10(ratio) / math.log10(10)))
    penalty = 30 * min(1.0, max(0.0, spread_pct) / max_spread_pct) if max_spread_pct > 0 else 0
    return round(max(0.0, base - penalty), 1)


def corroboration_score(primary_confirmed: bool, other_source_types: int) -> float:
    if primary_confirmed:
        return 100.0
    if other_source_types >= 1:
        return 70.0
    return 40.0


def total_score(components: dict[str, float]) -> tuple[float, dict]:
    breakdown = {}
    total = 0.0
    for k, w in WEIGHTS.items():
        v = max(0.0, min(100.0, float(components.get(k, 0))))
        breakdown[k] = {"value": round(v, 1), "weight": w, "contribution": round(v * w, 2)}
        total += v * w
    return round(total, 2), breakdown
