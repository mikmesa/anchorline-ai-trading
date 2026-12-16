"""Read models shared by the dashboard and the email reports. All figures come from persisted Alpaca data."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from . import settings as S
from .db import (EmailReport, HealthEvent, IncomingEmail, NewsEvent, Order, SchedulerExecution, Trade, TradeProposal,
                 kv_get)


def portfolio(s: Session) -> dict:
    acct = kv_get(s, "latest_account") or {}
    positions = kv_get(s, "latest_positions") or []
    have = bool(acct)
    equity = float(acct.get("equity") or 0)
    cash = float(acct.get("cash") or 0)
    invested = sum(float(p.get("market_value") or 0) for p in positions)
    unrealized = sum(float(p.get("unrealized_pl") or 0) for p in positions)
    closed = s.execute(select(Trade).where(Trade.status == "closed")).scalars().all()
    realized = sum(t.realized_pnl or 0 for t in closed)
    last_eq = float(acct.get("last_equity") or 0)
    return {
        "available": have, "equity": equity, "cash": cash, "invested": invested,
        "buying_power": float(acct.get("buying_power") or 0),
        "starting_capital": S.STARTING_CAPITAL,
        "pnl": equity - S.STARTING_CAPITAL if have else 0.0,
        "return_pct": (equity / S.STARTING_CAPITAL - 1) * 100 if have else 0.0,
        "realized": realized, "unrealized": unrealized,
        "exposure_pct": invested / equity * 100 if equity else 0.0,
        "cash_pct": cash / equity * 100 if equity else 0.0,
        "day_change": equity - last_eq if have and last_eq else 0.0,
        "day_change_pct": (equity / last_eq - 1) * 100 if have and last_eq else 0.0,
        "positions": positions,
    }


def trade_counts(s: Session) -> dict:
    def cnt(*conds):
        q = select(func.count()).select_from(Trade)
        for c in conds:
            q = q.where(c)
        return s.execute(q).scalar_one()
    completed = cnt(Trade.status == "closed", Trade.is_external.is_(False), Trade.entry_qty > 0)
    return {
        "completed": completed,
        "open": cnt(Trade.status.in_(["open", "exit_pending"])),
        "pending_entry": cnt(Trade.status == "pending_entry"),
        "pending_orders": s.execute(select(func.count()).select_from(Order).where(
            Order.status.in_(["submitting", "unknown", "new", "accepted", "pending_new", "partially_filled"]))).scalar_one(),
        "orders_total": s.execute(select(func.count()).select_from(Order)).scalar_one(),
        "rejected_proposals": s.execute(select(func.count()).select_from(TradeProposal)
                                        .where(TradeProposal.decision == "rejected")).scalar_one(),
        "events_total": s.execute(select(func.count()).select_from(NewsEvent)).scalar_one(),
        "target": S.TARGET_COMPLETED_TRADES,
        "progress_pct": min(100.0, completed / S.TARGET_COMPLETED_TRADES * 100),
    }


def last_successes(s: Session) -> dict:
    keys = ["news", "market_data", "alpaca_sync", "trading_cycle", "report", "email_poll", "scheduler_heartbeat"]
    return {k: kv_get(s, f"last_success:{k}") for k in keys}


def rejection_summary(s: Session, since: datetime) -> dict[str, int]:
    rows = s.execute(select(NewsEvent.rejection_reason).where(NewsEvent.status == "rejected")
                     .where(NewsEvent.first_seen_at >= since)).scalars().all()
    buckets: dict[str, int] = {}
    for r in rows:
        r = r or "unspecified"
        key = ("Duplicate/syndicated copy" if r.startswith("Duplicate") else
               "Stale news" if r.startswith("Stale") or "stale" in r[:40] else
               "No ticker / ambiguous ticker" if "ticker" in r.lower()[:40] else
               "Neutral or unclear direction" if r.startswith("No clear directional") else
               "Bearish (long-only)" if r.startswith("Bearish") else
               "Commentary/noise" if ("commentary" in r.lower() or "solicitation" in r.lower() or "Preview" in r) else
               "Macro context only" if r.startswith("Macro") else
               "Source credibility" if "credibility" in r.lower()[:30] else
               "Score/risk checks" if ("Score" in r or "Circuit" in r or "Market is closed" in r or "Spread" in r
                                       or "volume" in r or "priced in" in r.lower()) else "Other")
        buckets[key] = buckets.get(key, 0) + 1
    return dict(sorted(buckets.items(), key=lambda kv: -kv[1]))


def recent_health(s: Session, limit: int = 30) -> list[HealthEvent]:
    return s.execute(select(HealthEvent).order_by(HealthEvent.created_at.desc()).limit(limit)).scalars().all()


def scheduler_status(s: Session) -> list[dict]:
    jobs = s.execute(select(SchedulerExecution.job, func.max(SchedulerExecution.started_at))
                     .group_by(SchedulerExecution.job)).all()
    out = []
    for job, last in jobs:
        row = s.execute(select(SchedulerExecution).where(SchedulerExecution.job == job)
                        .order_by(SchedulerExecution.started_at.desc()).limit(1)).scalar_one()
        out.append({"job": job, "last_run": row.started_at, "status": row.status, "detail": row.detail[:200]})
    return sorted(out, key=lambda r: r["job"])
