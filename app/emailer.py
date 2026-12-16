"""Outgoing email (SMTP or Resend) and daily/final report generation."""
from __future__ import annotations

import html as _html
import smtplib
import ssl
from datetime import date, datetime, timedelta, timezone
from email.message import EmailMessage
from email.utils import make_msgid

import httpx
from sqlalchemy import select
from sqlalchemy.orm import Session

from . import settings as S
from .broker import scrub
from .costs import cost_summary
from .db import (ConfigHistory, CredibilityHistory, EmailInstruction, EmailReport, IncomingEmail, NewsEvent, Order,
                 Trade, as_utc, kv_get, utcnow)
from .market_calendar import IST, NY, fmt_both, fmt_ist
from .metrics import portfolio, recent_health, rejection_summary, trade_counts
from .runtime_config import load_config


def send_email(settings: S.Settings, to: str, subject: str, text: str, html: str | None = None,
               in_reply_to: str | None = None) -> tuple[bool, str]:
    """Returns (accepted_by_provider, provider_response). Never includes credentials in the message."""
    if not settings.smtp_configured:
        return False, "not_configured: no SMTP/Resend credentials"
    try:
        if settings.resend_api_key and not settings.smtp_host:
            body = {"from": settings.email_sender, "to": [to], "subject": subject, "text": text}
            if html:
                body["html"] = html
            if in_reply_to:
                body["headers"] = {"In-Reply-To": in_reply_to, "References": in_reply_to}
            r = httpx.post("https://api.resend.com/emails", json=body, timeout=20,
                           headers={"Authorization": f"Bearer {settings.resend_api_key}"})
            if r.status_code >= 400:
                return False, f"resend HTTP {r.status_code}: {r.text[:300]}"
            return True, f"resend accepted id={r.json().get('id')}"
        msg = EmailMessage()
        msg["From"] = settings.email_sender
        msg["To"] = to
        msg["Subject"] = subject
        msg["Message-ID"] = make_msgid(domain=settings.email_sender.split("@")[-1] or "anchorline.local")
        if in_reply_to:
            msg["In-Reply-To"] = in_reply_to
            msg["References"] = in_reply_to
        msg.set_content(text)
        if html:
            msg.add_alternative(html, subtype="html")
        ctx = ssl.create_default_context()
        if settings.smtp_port == 465:
            with smtplib.SMTP_SSL(settings.smtp_host, 465, context=ctx, timeout=30) as smtp:
                smtp.login(settings.smtp_username, settings.smtp_password)
                refused = smtp.send_message(msg)
        else:
            with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=30) as smtp:
                smtp.starttls(context=ctx)
                smtp.login(settings.smtp_username, settings.smtp_password)
                refused = smtp.send_message(msg)
        if refused:
            return False, f"smtp refused recipients: {list(refused)}"
        return True, f"smtp accepted message-id={msg['Message-ID']}"
    except Exception as e:  # noqa: BLE001
        return False, scrub(f"{type(e).__name__}: {e}", settings)[:500]


def _money(x: float | None) -> str:
    return "—" if x is None else f"${x:,.2f}"


def build_report(s: Session, settings: S.Settings, report_day: date, kind: str = "daily", catch_up: bool = False,
                 safety: dict | None = None) -> tuple[str, str, str]:
    """Plain-text + HTML report built only from persisted Alpaca/engine data."""
    cfg, version = load_config(s)
    p = portfolio(s)
    c = trade_counts(s)
    since = utcnow() - timedelta(hours=30)
    title_day = report_day.strftime("%d %b %Y")
    subject = (f"Anchorline Capital | AI Trading Report | {title_day}" if kind == "daily"
               else f"Anchorline Capital | AI Trading Report | Final Pilot Summary | {title_day}")
    opened = s.execute(select(Trade).where(Trade.entry_filled_at >= since).where(Trade.entry_qty > 0)).scalars().all()
    closed = s.execute(select(Trade).where(Trade.status == "closed").where(Trade.exit_filled_at >= since)).scalars().all()
    if kind == "final":
        opened = s.execute(select(Trade).where(Trade.entry_qty > 0)).scalars().all()
        closed = s.execute(select(Trade).where(Trade.status == "closed")).scalars().all()
    still_open = s.execute(select(Trade).where(Trade.status.in_(["open", "exit_pending"]))).scalars().all()
    fills = s.execute(select(Order).where(Order.filled_qty > 0).where(Order.updated_at >= (since if kind == "daily" else datetime(2000, 1, 1, tzinfo=timezone.utc)))
                      .order_by(Order.updated_at)).scalars().all()
    rejections = rejection_summary(s, since if kind == "daily" else datetime(2000, 1, 1, tzinfo=timezone.utc))
    cred = s.execute(select(CredibilityHistory).order_by(CredibilityHistory.created_at.desc()).limit(10)).scalars().all()
    inc = s.execute(select(IncomingEmail).where(IncomingEmail.created_at >= since)).scalars().all()
    instr = s.execute(select(EmailInstruction).where(EmailInstruction.created_at >= since)).scalars().all()
    health_rows = [h for h in recent_health(s, 50) if h.status in ("error", "degraded") and as_utc(h.created_at) >= since]
    costs = cost_summary(s)
    safety = safety or kv_get(s, "safety_check") or {}
    rc_issue = kv_get(s, "reconciliation_issue")

    L: list[str] = []
    add = L.append
    add(subject)
    add("=" * len(subject))
    add(f"1. Reporting date: {title_day} (US session date). Generated {fmt_both(utcnow())}.")
    if catch_up:
        add("   NOTE: catch-up report — the system was activated after today's scheduled pre-market time. Not backdated.")
    add(f"   Activation timestamp: {kv_get(s, 'activated_at') or 'unknown'} UTC. No activity is claimed before activation.")
    add(f"2. System status: {'OPERATIONAL' if safety.get('ok') else 'TRADING DISABLED'} — PAPER TRADING ONLY")
    add(f"3. Alpaca paper-account connectivity: {'verified' if safety.get('ok') else 'NOT verified'}; "
        f"last sync {kv_get(s, 'last_success:alpaca_sync') or 'never'}")
    if p["available"]:
        add(f"4. Portfolio equity: {_money(p['equity'])}")
        add(f"5. Cash balance: {_money(p['cash'])} ({p['cash_pct']:.1f}% of equity)")
        add(f"6. Invested amount: {_money(p['invested'])} ({p['exposure_pct']:.1f}% exposure)")
        add(f"7. Total portfolio return: {p['return_pct']:+.3f}% ({_money(p['pnl'])}) vs $100,000 start")
        add(f"8. Realised P&L (closed round trips, from Alpaca fills): {_money(p['realized'])}")
        add(f"9. Unrealised P&L (open positions, latest Alpaca prices): {_money(p['unrealized'])}")
        add(f"10. Previous session performance: {_money(p['day_change'])} ({p['day_change_pct']:+.3f}%)")
    else:
        add("4–10. Portfolio figures unavailable: Alpaca account has not been synchronised (no data is estimated).")
    add(f"11. New positions opened ({len(opened)}):")
    for t in opened:
        add(f"   - {t.symbol}: {t.entry_qty:g} sh @ {_money(t.entry_avg_price)} on {fmt_both(t.entry_filled_at)}; "
            f"deadline {fmt_both(t.exit_deadline)}")
    add(f"12. Positions closed ({len(closed)}):")
    for t in closed:
        add(f"   - {t.symbol}: exit {t.exit_qty:g} sh @ {_money(t.exit_avg_price)} ({t.exit_reason}); "
            f"P&L {_money(t.realized_pnl)} ({(t.return_pct or 0):+.2f}%)")
    add(f"13. Positions still open ({len(still_open)}):")
    for t in still_open:
        add(f"   - {t.symbol}: {t.entry_qty - t.exit_qty:g} sh, entry {_money(t.entry_avg_price)}, must exit by {fmt_both(t.exit_deadline)}"
            + (" [external position, not system-opened]" if t.is_external else ""))
    add(f"14. Actual fills (Alpaca-confirmed) ({len(fills)}):")
    for o in fills:
        add(f"   - {o.side.upper()} {o.filled_qty:g} {o.symbol} @ {_money(o.filled_avg_price)} ({o.status}, {o.client_order_id})")
    add("15–17. Supporting news, URLs and rationale for each trade:")
    for t in {x.id: x for x in opened + closed + still_open}.values():
        ev = s.get(NewsEvent, t.event_id) if t.event_id else None
        if ev:
            add(f"   - {t.symbol}: {ev.headline}")
            add(f"     Source: {ev.publisher} | published {fmt_both(ev.published_at)} | {ev.url}")
            add(f"     Why: {t.reasoning}")
    if not (opened or closed):
        add("")
        add("NO TRADES EXECUTED in this reporting window.")
        reasons = []
        if not safety.get("ok"):
            reasons.append("trading disabled because the Alpaca paper-account safety check has not passed")
        if rejections:
            reasons.append("no event cleared the evidence, credibility, freshness and risk thresholds — "
                           + ", ".join(f"{k}: {v}" for k, v in list(rejections.items())[:6]))
        else:
            reasons.append("no sufficiently credible, fresh, company-specific news was ingested")
        add("Why: " + "; ".join(reasons) + ".")
    add(f"18. Rejected opportunities (summary): " + (", ".join(f"{k}: {v}" for k, v in rejections.items()) or "none recorded"))
    add("19. Source credibility updates:")
    if cred:
        for ch in cred:
            add(f"   - {ch.source_id}: {ch.previous:.1f} → {ch.new:.1f} ({ch.reason[:140]})")
    else:
        add("   - None yet (credibility updates only after completed round trips).")
    add("20. Risk-control status:")
    add(f"   max position {cfg.max_position_pct}% (hard 10%), cash reserve ≥{cfg.cash_reserve_pct}%, max exposure "
        f"{cfg.max_exposure_pct}%, daily loss breaker {cfg.daily_loss_limit_pct}%, drawdown breaker {cfg.max_drawdown_pct}%, "
        f"max hold {cfg.max_holding_sessions} session(s) (hard 3), stop {cfg.stop_loss_pct}% / target {cfg.take_profit_pct}%")
    add(f"   paused={cfg.trading_paused}, new entries={cfg.new_entries_enabled}, excluded={cfg.excluded_symbols or 'none'}, "
        f"reconciliation={'OK' if not rc_issue else rc_issue}")
    add(f"21. Completed round-trip trades: {c['completed']} / {c['target']} "
        f"(open {c['open']}, pending orders {c['pending_orders']}, rejected proposals {c['rejected_proposals']})")
    if kind == "final" and c["completed"] < c["target"]:
        add(f"   Shortfall: {c['target'] - c['completed']} trades. The system did not force trades without qualifying "
            f"evidence; activation occurred on {kv_get(s, 'activated_at') or 'unknown'} UTC.")
    add(f"22. Estimated operating cost: today {_money(costs['today'])}, cumulative {_money(costs['cumulative'])}"
        + (f", per completed trade {_money(costs['per_completed_trade'])}" if costs["per_completed_trade"] else "")
        + " (fixed allocations and estimates; untracked items listed on dashboard)")
    add("23. Errors / degraded services:")
    if health_rows:
        seen = set()
        for h in health_rows:
            key = (h.component, h.message[:80])
            if key in seen:
                continue
            seen.add(key)
            add(f"   - [{h.status}] {h.component}: {h.message[:200]}")
            if len(seen) >= 10:
                break
    else:
        add("   - None in this window.")
    add(f"24. Incoming instructions: {len(inc)} email(s) received; "
        f"{sum(1 for i in instr if i.decision == 'applied')} change(s) applied, "
        f"{sum(1 for i in instr if i.decision == 'rejected')} rejected, "
        f"{sum(1 for i in instr if i.decision == 'ambiguous')} needing clarification. Config version v{version}.")
    for i in instr:
        add(f"   - {i.decision.upper()}: \"{i.instruction_text[:120]}\" {('→ ' + i.reason[:160]) if i.reason else ''}")
    if kind == "final":
        add("")
        add("PILOT ASSESSMENT — what is proven and what is not")
        for sec, lines in final_status_sections(s).items():
            add(f"{sec}:")
            for ln in lines:
                add(f"   - {ln}")
    add("")
    add("Execution is on the Alpaca PAPER account only. Figures are taken from Alpaca; paper fills do not reproduce real "
        "market impact. No brokerage fees are assumed. Times shown in IST and US Eastern.")
    if settings.public_url:
        add(f"Dashboard: {settings.public_url}")
    text = "\n".join(L)
    html = ("<div style='font-family:-apple-system,Segoe UI,Arial,sans-serif;font-size:14px;color:#1b2430'>"
            "<div style='background:#7a1f1f;color:#fff;padding:6px 10px;font-weight:600;letter-spacing:.04em'>"
            "PAPER TRADING ONLY</div><pre style='white-space:pre-wrap;font-family:ui-monospace,Menlo,monospace;"
            "font-size:12.5px;line-height:1.5'>" + _html.escape(text) + "</pre></div>")
    return subject, text, html


def deliver_report(s: Session, settings: S.Settings, report_key: str, kind: str, report_day: date, catch_up: bool,
                   scheduled_for: datetime | None) -> EmailReport:
    """Idempotent: one row per report_key; retries only when not yet sent."""
    row = s.execute(select(EmailReport).where(EmailReport.report_key == report_key)).scalar_one_or_none()
    if row and row.status == "sent":
        return row
    subject, text, html = build_report(s, settings, report_day, kind, catch_up)
    if row is None:
        row = EmailReport(report_key=report_key, report_type=kind, subject=subject, body_text=text, body_html=html,
                          recipient=settings.email_recipient, status="generated", is_catch_up=catch_up,
                          scheduled_for=scheduled_for)
        s.add(row)
        s.flush()
    else:
        row.subject, row.body_text, row.body_html = subject, text, html
    ok, resp = send_email(settings, settings.email_recipient, subject, text, html)
    row.attempts += 1
    row.provider_response = resp
    if ok:
        row.status, row.sent_at = "sent", utcnow()
    else:
        row.status = "not_configured" if resp.startswith("not_configured") else "failed"
    return row


def final_status_sections(s: Session) -> dict[str, list[str]]:
    """Built / tested / deployed / actually executed / unverified / needs improvement — computed from records."""
    from sqlalchemy import func, select

    from .assessment import measurement
    from .db import BackupRecord, EvalRun, EmailReport, Fill, Trade
    m = measurement(s)
    ev = s.execute(select(EvalRun).order_by(EvalRun.created_at.desc()).limit(1)).scalar_one_or_none()
    fills = s.execute(select(func.count()).select_from(Fill)).scalar_one()
    sent = s.execute(select(func.count()).select_from(EmailReport).where(EmailReport.status == "sent")).scalar_one()
    backups = s.execute(select(func.count()).select_from(BackupRecord).where(BackupRecord.status == "verified")).scalar_one()
    closed = s.execute(select(func.count()).select_from(Trade).where(Trade.status == "closed")
                       .where(Trade.entry_qty > 0)).scalar_one()
    o = m["operational"]
    return {
        "Built": ["News ingestion (SEC, wires, Alpaca News, Fed, BLS), evidence-sufficiency loop, rules classifier with "
                  "optional LLM veto, explainable scoring, independent risk engine, Alpaca paper execution and "
                  "reconciliation, exits, kill criteria, email reports and commands, dashboards, learning loop, "
                  "evaluation harness, backups"],
        "Tested": [f"Evaluation harness: {ev.passed}/{ev.total} cases passed (critical failures {ev.critical_failed})"
                   if ev else "Evaluation harness: no stored run",
                   "Unit/integration tests run with pytest against a mock broker before deployment (not on live data)"],
        "Deployed": [f"Scheduler uptime {o['uptime'].get('pct')}% since activation (heartbeat-based)"],
        "Actually executed": [f"{fills} Alpaca fill(s); {closed} completed round trip(s); {sent} report(s) delivered; "
                              f"{o['instructions'] or 'no'} email instruction decision(s); {backups} verified backup(s)"],
        "Unverified": ["Whether the classifier's direction calls beat chance — too few scored trades to tell"
                       if m["decision_quality"]["signals_scored"] < 20 else
                       f"Signal accuracy {m['decision_quality']['signal_accuracy_pct']}% on "
                       f"{m['decision_quality']['signals_scored']} trades is still a small sample",
                       "Paper fills do not reproduce real-market slippage or impact",
                       "Analyst time saved is an estimate from the 2 h/day baseline, not measured"],
        "Needs improvement": [x for x in [
            "Feeds that blocked automated access" if o["feed_polls"].get("error") else None,
            "Undelivered reports" if o["reports"]["failed_or_unconfigured"] else None,
            "Open escalations remain" if o["open_escalations"] else None,
            "Round-trip target not reached" if m["financial"]["completed_round_trips"] < 20 else None,
        ] if x] or ["No outstanding issue recorded"],
    }
