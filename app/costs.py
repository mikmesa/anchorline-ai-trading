"""Operating-cost ledger. Every row says whether it is metered, estimated, a fixed allocation or unknown."""
from __future__ import annotations

from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from .db import CostEntry, Trade, utcnow
from .market_calendar import IST
from .settings import Settings


def ist_today() -> str:
    return datetime.now(IST).date().isoformat()


def _upsert(s: Session, day: str, item: str, **fields) -> CostEntry:
    row = s.execute(select(CostEntry).where(CostEntry.cost_date == day).where(CostEntry.item == item)).scalar_one_or_none()
    if row is None:
        row = CostEntry(cost_date=day, item=item, **fields)
        s.add(row)
    else:
        for k, v in fields.items():
            setattr(row, k, v)
    return row


def record_llm_usage(s: Session, settings: Settings, usage: dict) -> None:
    day = ist_today()
    for kind, rate in (("input", settings.llm_input_usd_per_mtok), ("output", settings.llm_output_usd_per_mtok)):
        tokens = float(usage.get(f"{kind}_tokens", 0) or 0)
        row = s.execute(select(CostEntry).where(CostEntry.cost_date == day)
                        .where(CostEntry.item == f"llm_{kind}_tokens")).scalar_one_or_none()
        total = (row.quantity if row else 0) + tokens
        _upsert(s, day, f"llm_{kind}_tokens", category="LLM API", basis="estimated", quantity=total, unit="tokens",
                amount_usd=round(total / 1e6 * rate, 4),
                note=f"Token counts metered from API responses; charge estimated at ${rate}/M tokens ({settings.llm_model}).")


def record_daily_fixed_costs(s: Session, settings: Settings) -> None:
    day = ist_today()
    _upsert(s, day, "hosting", category="Hosting", basis="fixed_allocated",
            amount_usd=round(settings.hosting_monthly_usd / 30, 4), quantity=1, unit="day",
            note=f"${settings.hosting_monthly_usd}/month always-on web service allocated per day (configured estimate).")
    _upsert(s, day, "persistent_disk", category="Database", basis="fixed_allocated",
            amount_usd=round(settings.disk_monthly_usd / 30, 4), quantity=1, unit="day",
            note=f"${settings.disk_monthly_usd}/month persistent disk for SQLite allocated per day (configured estimate).")
    _upsert(s, day, "alpaca_market_data", category="Market data", basis="estimated", amount_usd=0.0, quantity=1,
            unit="day", note="Alpaca Basic (free) market-data plan with paper account; no metered charge expected.")
    _upsert(s, day, "news_feeds", category="News", basis="estimated", amount_usd=0.0, quantity=1, unit="day",
            note="SEC EDGAR, Federal Reserve, BLS, press-release RSS and Alpaca News are free public/included feeds.")
    _upsert(s, day, "email", category="Email", basis="fixed_allocated",
            amount_usd=round(settings.email_monthly_usd / 30, 4), quantity=1, unit="day",
            note="Email provider cost allocation (configured).")
    if not settings.llm_enabled:
        _upsert(s, day, "llm_not_used", category="LLM API", basis="actual_metered", amount_usd=0.0, quantity=0,
                unit="calls", note="No runtime LLM key configured: deterministic rules used, zero LLM calls made.")
    _upsert(s, day, "untracked", category="Other", basis="unknown", amount_usd=None, quantity=0, unit="",
            note="Not tracked: developer/assistant time used to build the system, GitHub, domain, taxes and FX.")


def cost_summary(s: Session) -> dict:
    rows = s.execute(select(CostEntry).order_by(CostEntry.cost_date, CostEntry.item)).scalars().all()
    by_day: dict[str, float] = {}
    for r in rows:
        by_day[r.cost_date] = by_day.get(r.cost_date, 0.0) + (r.amount_usd or 0.0)
    cumulative = sum(by_day.values())
    completed = s.execute(select(Trade).where(Trade.status == "closed").where(Trade.is_external.is_(False))).scalars().all()
    return {"rows": rows, "by_day": by_day, "cumulative": round(cumulative, 4),
            "today": round(by_day.get(ist_today(), 0.0), 4),
            "per_completed_trade": round(cumulative / len(completed), 4) if completed else None,
            "has_unknown": any(r.basis == "unknown" for r in rows)}


def llm_spend_today(s: Session) -> float:
    rows = s.execute(select(CostEntry).where(CostEntry.cost_date == ist_today())
                     .where(CostEntry.item.in_(["llm_input_tokens", "llm_output_tokens"]))).scalars().all()
    return sum(r.amount_usd or 0 for r in rows)
