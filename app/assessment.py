"""Product framing (3 Ps, outcomes, assumptions), measurement plan, daily review and five-dimension trust audit.

Every number here is computed from persisted records. Operational success is reported separately from
financial performance: a technically successful trade is not necessarily a good investment decision.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from statistics import median

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from . import settings as S
from .costs import cost_summary
from .db import (AuditLog, BackupRecord, ConfigHistory, EmailInstruction, EmailReport, Escalation, EvalRun,
                 ExplanationFeedback, HealthEvent, IncomingEmail, KillEvent, LearningRecord, NewsEvent, NewsSource,
                 Order, PortfolioSnapshot, SchedulerExecution, SourcePoll, Trade, TradeProposal, as_utc, kv_get,
                 utcnow)
from .metrics import portfolio, trade_counts

THREE_PS = {
    "person": [
        ("Karthik", "Investment head and primary operational user: needs full reasoning, evidence, risk, cost and health."),
        ("Mr Anand", "Owner and portfolio-level decision-maker: needs a plain-language summary of capital, return and risk."),
        ("Investment committee", "Governance, risk and accountability: needs every decision independently verifiable."),
        ("The 14 families", "Beneficiaries: need visibility of their own share without seeing other families' data."),
    ],
    "problem": [
        "Manual news research takes about two hours every trading day.",
        "Investment decisions must be backed by evidence.",
        "The system must run autonomously, including overnight in India.",
        "A single poor decision must not jeopardise the portfolio.",
        "The committee needs complete trade traceability.",
        "Source quality must improve with experience.",
    ],
    "promise": ("An autonomous, evidence-driven paper-trading system that attempts to grow the practice portfolio while "
                "enforcing the committee's constraints, maintaining an auditable decision trail and communicating its "
                "actions. The emotional promise is confidence, control and visibility — not guaranteed returns."),
}

RESEARCH_HOURS_PER_DAY_BASELINE = 2.0


def baseline(s: Session) -> dict:
    b = kv_get(s, "baseline") or {}
    return {"initial_capital": S.STARTING_CAPITAL, "manual_research_hours_per_day": RESEARCH_HOURS_PER_DAY_BASELINE,
            "activated_at": kv_get(s, "activated_at"), **b}


def capture_baseline(s: Session, account: dict, positions: list[dict], open_orders: int) -> None:
    if kv_get(s, "baseline"):
        return
    from .db import kv_set
    kv_set(s, "baseline", {"captured_at": utcnow().isoformat(), "alpaca_equity": float(account.get("equity") or 0),
                           "alpaca_cash": float(account.get("cash") or 0), "starting_positions": len(positions),
                           "starting_position_symbols": [p.get("symbol") for p in positions],
                           "starting_open_orders": open_orders,
                           "note": "Captured from Alpaca at first successful sync. No earlier history is claimed."})


def _max_drawdown(s: Session) -> float | None:
    eqs = [r for (r,) in s.execute(select(PortfolioSnapshot.equity).order_by(PortfolioSnapshot.created_at))]
    if not eqs:
        return None
    peak, mdd = max(eqs[0], S.STARTING_CAPITAL), 0.0
    for e in eqs:
        peak = max(peak, e)
        mdd = min(mdd, (e - peak) / peak * 100)
    return round(mdd, 3)


def _uptime(s: Session) -> dict:
    act = kv_get(s, "activated_at")
    if not act:
        return {"pct": None, "detail": "Not activated"}
    start = datetime.fromisoformat(act)
    rows = [as_utc(r) for (r,) in s.execute(select(SchedulerExecution.started_at).where(SchedulerExecution.job == "heartbeat")
                                            .order_by(SchedulerExecution.started_at))]
    minutes = max(1, int((utcnow() - start).total_seconds() // 60))
    beats = len({(r.replace(second=0, microsecond=0)) for r in rows})
    gaps = [(b - a).total_seconds() / 60 for a, b in zip(rows, rows[1:]) if (b - a).total_seconds() > 300]
    return {"pct": round(min(100.0, beats / minutes * 100), 2), "expected_minutes": minutes, "heartbeats": beats,
            "gaps_over_5min": len(gaps), "longest_gap_min": round(max(gaps), 1) if gaps else 0}


def measurement(s: Session) -> dict:
    p = portfolio(s)
    c = trade_counts(s)
    closed = s.execute(select(Trade).where(Trade.status == "closed").where(Trade.is_external.is_(False))
                       .where(Trade.entry_qty > 0)).scalars().all()
    wins = [t for t in closed if (t.realized_pnl or 0) > 0]
    lr = s.execute(select(LearningRecord)).scalars().all()
    dir_scored = [r for r in lr if r.directional_accuracy in ("correct", "incorrect")]
    traded_events = s.execute(select(NewsEvent).where(NewsEvent.trade_id.is_not(None))).scalars().all()
    fresh_at_decision = []
    for e in traded_events:
        t = s.get(Trade, e.trade_id)
        if t:
            fresh_at_decision.append((as_utc(t.created_at) - as_utc(e.published_at)).total_seconds() / 60)
    first_seen_lag = [((as_utc(e.first_seen_at) - as_utc(e.published_at)).total_seconds() / 60)
                      for e in s.execute(select(NewsEvent).where(NewsEvent.feed != "federal_reserve")
                                         .order_by(NewsEvent.first_seen_at.desc()).limit(500)).scalars()]
    positions = p["positions"]
    max_conc = max([float(x.get("market_value") or 0) / p["equity"] * 100 for x in positions] or [0]) if p["equity"] else 0
    polls = s.execute(select(SourcePoll.status, func.count()).group_by(SourcePoll.status)).all()
    api_fail = s.execute(select(HealthEvent.component, func.count()).where(HealthEvent.status.in_(["error", "degraded"]))
                         .group_by(HealthEvent.component)).all()
    reports = s.execute(select(EmailReport)).scalars().all()
    instr = s.execute(select(EmailInstruction.decision, func.count()).group_by(EmailInstruction.decision)).all()
    inc = s.execute(select(IncomingEmail.classification, func.count()).group_by(IncomingEmail.classification)).all()
    orders = s.execute(select(Order.status, func.count()).group_by(Order.status)).all()
    kills = s.execute(select(KillEvent).where(KillEvent.state == "triggered")).scalars().all()
    costs = cost_summary(s)
    evidence_complete = [e for e in traded_events if (e.evidence_report or {}).get("sufficient")]
    fb = s.execute(select(ExplanationFeedback)).scalars().all()
    return {
        "financial": {
            "equity": p["equity"] if p["available"] else None, "return_pct": p["return_pct"] if p["available"] else None,
            "pnl": p["pnl"] if p["available"] else None, "realized": p["realized"], "unrealized": p["unrealized"],
            "max_drawdown_pct": _max_drawdown(s), "max_position_concentration_pct": round(max_conc, 2),
            "cash_pct": round(p["cash_pct"], 2) if p["available"] else None,
            "completed_round_trips": c["completed"], "win_rate_pct": round(len(wins) / len(closed) * 100, 1) if closed else None,
            "avg_return_pct": round(sum(t.return_pct or 0 for t in closed) / len(closed), 3) if closed else None,
            "avg_excess_vs_spy_pct": (round(sum(t.excess_return_pct or 0 for t in closed) / len(closed), 3)
                                      if closed else None),
        },
        "decision_quality": {
            "signal_accuracy_pct": (round(sum(1 for r in dir_scored if r.directional_accuracy == "correct")
                                          / len(dir_scored) * 100, 1) if dir_scored else None),
            "signals_scored": len(dir_scored),
            "classification_confirmed_by_primary": sum(1 for r in lr if r.classification_accuracy == "confirmed_by_primary"),
            "source_facts_contradicted": sum(1 for r in lr if r.source_factual_accuracy == "contradicted"),
            "traded_with_complete_evidence": f"{len(evidence_complete)}/{len(traded_events)}",
            "explanation_understood": (f"{sum(1 for f in fb if f.understood)}/{len(fb)}" if fb else "no feedback yet"),
            "explanation_source_verified": (f"{sum(1 for f in fb if f.verified_source)}/{len(fb)}" if fb else "no feedback yet"),
        },
        "operational": {
            "risk_violations": len([k for k in kills if k.criterion in ("position_limit_breach", "cash_reserve_breach",
                                                                         "failed_mandatory_exit")]),
            "kill_triggers": len(kills), "uptime": _uptime(s),
            "feed_polls": dict(polls), "api_failures_by_component": dict(api_fail),
            "median_news_lag_min": round(median(first_seen_lag), 1) if first_seen_lag else None,
            "median_news_age_at_decision_min": round(median(fresh_at_decision), 1) if fresh_at_decision else None,
            "reports": {"sent": sum(1 for r in reports if r.status == "sent"), "total": len(reports),
                        "failed_or_unconfigured": sum(1 for r in reports if r.status != "sent")},
            "instructions": dict(instr), "incoming_classification": dict(inc), "orders_by_status": dict(orders),
            "open_escalations": s.execute(select(func.count()).select_from(Escalation)
                                          .where(Escalation.status == "open")).scalar_one(),
            "cost_today_usd": costs["today"], "cost_cumulative_usd": costs["cumulative"],
            "cost_per_completed_trade_usd": costs["per_completed_trade"],
            "analyst_hours_replaced_estimate": _hours_replaced(s),
        },
    }


def _hours_replaced(s: Session) -> str:
    act = kv_get(s, "activated_at")
    if not act:
        return "n/a"
    days = len({r for (r,) in s.execute(select(func.date(SchedulerExecution.started_at))
                                        .where(SchedulerExecution.job == "trading_cycle")
                                        .where(SchedulerExecution.status == "ok")).all()})
    return (f"~{days * RESEARCH_HOURS_PER_DAY_BASELINE:.0f} h over {days} trading day(s) with autonomous cycles "
            f"(estimate: assumes the 2 h/day baseline; time saved is not directly measured)")


OUTCOMES = [
    ("growth", "Portfolio equity grows from $100,000 where opportunities justify trading (no return is promised)"),
    ("constraints", "Capital stays within every hard constraint (10% position, 20% cash, 60% exposure, 3-session hold)"),
    ("justified", "Every executed position has a genuine news justification published before the decision"),
    ("exits", "Every position is exited within the permitted period"),
    ("verifiable", "The committee can independently verify each decision from original evidence"),
    ("reporting", "Karthik receives an actionable report every US trading day before the open"),
    ("instructions", "Valid authorised email changes are applied without manual intervention"),
    ("learning", "Source learning measurably changes future evidence assessment"),
    ("autonomy", "The application keeps operating without the analyst"),
]


def outcome_status(s: Session, m: dict) -> list[dict]:
    trades = s.execute(select(Trade).where(Trade.is_external.is_(False)).where(Trade.entry_qty > 0)).scalars().all()
    justified = []
    for t in trades:
        ev = s.get(NewsEvent, t.event_id) if t.event_id else None
        justified.append(bool(ev and ev.url and as_utc(ev.published_at) <= as_utc(t.created_at)))
    late_exits = [t for t in trades if t.status == "closed" and t.exit_deadline and t.exit_filled_at
                  and as_utc(t.exit_filled_at) > as_utc(t.exit_deadline) + timedelta(minutes=10)]
    open_over = [t for t in trades if t.status in ("open", "exit_pending") and t.exit_deadline
                 and utcnow() > as_utc(t.exit_deadline) + timedelta(minutes=10)]
    f, o = m["financial"], m["operational"]
    applied = o["instructions"].get("applied", 0)
    cred_changes = s.execute(select(func.count()).select_from(NewsSource)
                             .where(NewsSource.current_credibility != NewsSource.initial_credibility)).scalar_one()

    def st(ok, unknown=False):
        return "not yet measurable" if unknown else ("met" if ok else "not met")
    return [
        {"id": "growth", "status": st((f["return_pct"] or 0) > 0, f["return_pct"] is None),
         "evidence": f"Return {f['return_pct']:+.3f}%" if f["return_pct"] is not None else "Alpaca not synchronised"},
        {"id": "constraints", "status": st(o["risk_violations"] == 0),
         "evidence": f"{o['risk_violations']} hard-constraint kill triggers; max concentration {f['max_position_concentration_pct']}%"},
        {"id": "justified", "status": st(all(justified), not trades),
         "evidence": f"{sum(justified)}/{len(trades)} positions link to a dated original source published before entry"},
        {"id": "exits", "status": st(not late_exits and not open_over, not trades),
         "evidence": f"{len(late_exits)} late exits, {len(open_over)} overdue open positions"},
        {"id": "verifiable", "status": st(all(justified), not trades),
         "evidence": "Each trade page shows evidence, score breakdown, evidence checks, risk checks, orders and fills"},
        {"id": "reporting", "status": st(o["reports"]["sent"] > 0 and o["reports"]["failed_or_unconfigured"] == 0,
                                         o["reports"]["total"] == 0),
         "evidence": f"{o['reports']['sent']}/{o['reports']['total']} reports delivered"},
        {"id": "instructions", "status": st(applied > 0, not o["instructions"]),
         "evidence": f"Instruction decisions: {o['instructions'] or 'none received'}"},
        {"id": "learning", "status": st(cred_changes > 0, m["decision_quality"]["signals_scored"] == 0),
         "evidence": f"{cred_changes} sources changed credibility; {m['decision_quality']['signals_scored']} scored signals"},
        {"id": "autonomy", "status": st((o["uptime"].get("pct") or 0) >= 95, o["uptime"].get("pct") is None),
         "evidence": f"Scheduler uptime {o['uptime'].get('pct')}% (heartbeat-based), longest gap {o['uptime'].get('longest_gap_min')} min"},
    ]


def assumptions(s: Session, m: dict) -> list[dict]:
    o, dq = m["operational"], m["decision_quality"]
    polls = o["feed_polls"]
    return [
        {"assumption": "Free public feeds provide enough fresh, company-specific news", "status":
            "partially validated" if polls.get("ok") else "unproven",
         "evidence": f"Feed polls: {polls}. SEC requires a contact User-Agent; GlobeNewswire blocks automated access."},
        {"assumption": "Rule-based classification identifies direction correctly", "status":
            "unproven" if dq["signals_scored"] < 5 else "being measured",
         "evidence": f"Signal accuracy {dq['signal_accuracy_pct']}% on {dq['signals_scored']} scored trades; "
                     "offline evaluation harness results on the Evaluation page"},
        {"assumption": "Initial source credibility scores are reasonable", "status": "unproven (engineering assumption)",
         "evidence": "Only completed trades can update them; the pilot window allows few observations"},
        {"assumption": "20 qualifying round trips are available in the pilot window", "status":
            "validated" if m["financial"]["completed_round_trips"] >= 20 else "unproven",
         "evidence": f"{m['financial']['completed_round_trips']} completed; activation on {kv_get(s, 'activated_at')}"},
        {"assumption": "Paper fills approximate executable prices", "status": "unproven",
         "evidence": "Paper trading does not model market impact; fees assumed zero"},
        {"assumption": "Automation replaces ~2 h/day of analyst research", "status": "estimate, not measured",
         "evidence": o["analyst_hours_replaced_estimate"]},
        {"assumption": "Backups can restore the system", "status":
            "validated" if s.execute(select(BackupRecord).where(BackupRecord.status == "verified")).first() else "unproven",
         "evidence": "Restore test opens each backup copy, runs integrity_check and compares row counts"},
    ]


def trust_audit(s: Session, m: dict) -> list[dict]:
    """Five dimensions, each backed by concrete evidence rather than a green light."""
    ev_run = s.execute(select(EvalRun).order_by(EvalRun.created_at.desc()).limit(1)).scalar_one_or_none()
    cfg_versions = s.execute(select(func.count()).select_from(ConfigHistory)).scalar_one()
    rejected = s.execute(select(func.count()).select_from(NewsEvent).where(NewsEvent.status == "rejected")
                         .where(NewsEvent.rejection_reason.is_not(None))).scalar_one()
    total_rej = s.execute(select(func.count()).select_from(NewsEvent).where(NewsEvent.status == "rejected")).scalar_one()
    insufficient = s.execute(select(func.count()).select_from(NewsEvent)
                             .where(NewsEvent.rejection_reason.like("Insufficient evidence%"))).scalar_one()
    failed_polls = s.execute(select(func.count()).select_from(SourcePoll).where(SourcePoll.status == "error")).scalar_one()
    trades = s.execute(select(Trade).where(Trade.is_external.is_(False)).where(Trade.entry_qty > 0)).scalars().all()
    traceable = 0
    for t in trades:
        ev = s.get(NewsEvent, t.event_id) if t.event_id else None
        prop = s.get(TradeProposal, t.proposal_id) if t.proposal_id else None
        orders = s.execute(select(func.count()).select_from(Order).where(Order.trade_id == t.id)).scalar_one()
        if ev and ev.url and prop and prop.risk_checks and orders:
            traceable += 1
    last_report = s.execute(select(EmailReport).where(EmailReport.status == "sent")
                            .order_by(EmailReport.sent_at.desc()).limit(1)).scalar_one_or_none()
    replies = s.execute(select(IncomingEmail).where(IncomingEmail.reply_status.like("sent%"))).scalars().all()
    last_hb = kv_get(s, "last_success:scheduler_heartbeat")
    backups = s.execute(select(BackupRecord).order_by(BackupRecord.created_at.desc()).limit(1)).scalar_one_or_none()
    restarts = s.execute(select(func.count()).select_from(AuditLog).where(AuditLog.action == "startup_recovery")).scalar_one()
    reverts = s.execute(select(func.count()).select_from(EmailInstruction).where(EmailInstruction.parsed_key == "__revert__")
                        .where(EmailInstruction.decision == "applied")).scalar_one()
    open_esc = m["operational"]["open_escalations"]
    return [
        {"dimension": "Predictable", "question": "Same inputs and rules → same behaviour?", "evidence": [
            f"Latest evaluation run: {ev_run.passed}/{ev_run.total} passed, deterministic re-run "
            f"{'identical' if ev_run.deterministic else 'DIFFERED'} ({as_utc(ev_run.created_at):%d %b %H:%M} UTC)"
            if ev_run else "No evaluation run recorded yet",
            f"{cfg_versions} versioned configuration snapshot(s); every proposal stores the config it was judged under",
            "Risk engine is deterministic code; LLM output (if enabled) can only lower confidence, never approve a trade"]},
        {"dimension": "Honest", "question": "Does it disclose uncertainty and missing information?", "evidence": [
            f"{rejected}/{total_rej} rejected events carry an explicit reason; {insufficient} rejected for insufficient evidence "
            "with the missing items listed",
            f"{failed_polls} failed feed polls recorded and shown as failures (never as successes)",
            "Costs marked metered / estimated / allocated / unknown; quiet days reported as NO TRADES EXECUTED"]},
        {"dimension": "Verifiable", "question": "Can Karthik trace each decision to its evidence?", "evidence": [
            f"{traceable}/{len(trades)} executed trades link original URL + timestamp, stored risk checks and Alpaca orders",
            "Trade pages show evidence-sufficiency checks, score breakdown, counterarguments and learning applied",
            "Append-only audit log of decisions, orders, config changes, email handling and logins"]},
        {"dimension": "Responsive", "question": "Does it communicate status, errors and actions promptly?", "evidence": [
            f"Scheduler heartbeat: {last_hb or 'never'}",
            f"Last report delivered: {as_utc(last_report.sent_at):%d %b %H:%M} UTC" if last_report
            else "No report delivered yet (email may not be configured)",
            f"{len(replies)} instruction acknowledgements/clarifications sent; {open_esc} open escalation(s) visible"]},
        {"dimension": "Recoverable", "question": "Can it restore state, undo changes and recover?", "evidence": [
            f"Latest backup: {backups.status} at {as_utc(backups.created_at):%d %b %H:%M} UTC "
            f"(restore test: integrity {backups.restore_test.get('integrity')})" if backups else "No backup taken yet",
            f"{restarts} restart recoveries logged (reconcile with Alpaca, no order replay)",
            f"Configuration undo available by email ('undo the last configuration change'); {reverts} revert(s) applied"]},
    ]


def daily_review(s: Session, day: str) -> dict:
    m = measurement(s)
    findings = []
    since = utcnow() - timedelta(hours=24)
    for k in s.execute(select(KillEvent).where(KillEvent.created_at >= since)).scalars():
        findings.append(f"Kill criterion {k.criterion} {k.state}: {k.detail[:160]}")
    for p in s.execute(select(SourcePoll.feed, func.count()).where(SourcePoll.status == "error")
                       .where(SourcePoll.created_at >= since).group_by(SourcePoll.feed)).all():
        findings.append(f"Feed {p[0]} failed {p[1]} time(s)")
    for e in s.execute(select(Escalation).where(Escalation.status == "open")).scalars():
        findings.append(f"Open escalation [{e.severity}] {e.kind}: {e.message[:160]}")
    if m["operational"]["reports"]["failed_or_unconfigured"]:
        findings.append("At least one report was not delivered")
    if not findings:
        findings.append("No operational anomalies in the last 24 hours")
    return {"operational": m["operational"], "financial": m["financial"], "findings": findings}


# ---------------------------------------------------------------- data governance (static facts about this build)
DATA_FLOWS = [
    # (data, enters from, sent to LLM?, stored where, who can see it, retention / deletion, if provider fails)
    ("Alpaca API key & secret", "Render environment variables", "Never",
     "Process memory only — never in DB, logs, emails, HTML or Git", "Nobody via the app",
     "Rotate in Alpaca; delete env var in Render", "Trading disabled; dashboards show the failed safety check"),
    ("Account equity, cash, positions, orders, fills", "Alpaca paper API", "Never",
     "SQLite on the Render persistent disk (snapshots, orders, fills)", "Dashboards (public view read-only)",
     "Kept for the pilot audit; delete the disk to erase", "Last known state shown as stale; entries paused"),
    ("Public news headlines, summaries, URLs", "SEC, wires, Alpaca News, Fed, BLS", "Only if LLM enabled: ticker, "
     "headline and ≤1,500 chars of public text", "SQLite (news_events)", "Dashboards",
     "Kept for audit; never edited after the decision", "Feed failure logged; other feeds continue"),
    ("LLM classification output", "Anthropic API (optional)", "—", "Stored as a cross-check note on the event",
     "Dashboards", "With the event", "Rules-only classification continues; LLM can only veto, never approve"),
    ("Incoming command emails", "IMAP inbox (read-only, PEEK)", "Never",
     "Sender, subject, auth result, short body excerpt, parsed instructions", "Admin; public view redacts "
     "non-authorised senders and subjects", "Kept for audit", "Instructions wait in the inbox until IMAP recovers"),
    ("Outgoing reports", "Generated from DB", "Never", "Report HTML in SQLite", "Recipient + admin/public view",
     "Kept for audit", "Retried with backoff (max 12); failure shown on dashboard"),
    ("Dashboard credentials", "Render environment variables", "Never", "Scrypt hash in memory only",
     "Nobody", "Change the env var", "Public read-only view still works"),
    ("Family data", "None — only an equal 1/14 share is computed", "Never", "Not stored", "—", "—", "—"),
]

SECURITY_CONTROLS = [
    ("Paper-only", "Exact-match trading URL check; account number must start with 'PA'; no live fallback exists in code"),
    ("Secrets", "Env vars only; scrubbed from errors and logs; .env git-ignored; repository scanned before push"),
    ("Untrusted inputs", "News and email text are data. Rules decide; the optional LLM sees only public news text and "
     "can only lower confidence. Email changes apply only to whitelisted settings within immutable bounds"),
    ("Sender verification", "Exact authorised address plus SPF/DMARC result check; unauthorised mail is logged and "
     "ignored without reply"),
    ("Public view", "Read-only GET pages; no controls; redacts non-authorised senders, subjects and login IPs. "
     "Configuration changes are possible only by authenticated email"),
    ("Data minimisation", "No client names or family data stored; family view is a computed 1/14 share"),
]


def kill_criteria_table() -> list[dict]:
    from .safety_state import KILL_CRITERIA
    return [{"id": c.id, "level": c.level, "recovery": c.recovery, "description": c.description,
             "warning": c.warning_threshold} for c in KILL_CRITERIA]
