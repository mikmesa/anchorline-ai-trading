"""Kill criteria, escalations, backups and restore tests.

Kill levels:
  warning        – visible on dashboards and in the report; trading continues.
  pause_entries  – no new positions; exits, reconciliation, reporting and email continue.
  shutdown       – no new orders of any kind except broker-side risk reduction is impossible to trust,
                   so the system stops placing orders entirely (only used for wrong brokerage environment
                   and database corruption). Reporting and monitoring continue.

Recovery:
  auto    – the criterion clears automatically once the condition is no longer observed.
  manual  – requires an authenticated "resume trading" instruction from the authorised sender
            (after which the criterion is re-evaluated; it re-triggers if the condition persists).
No AI component can change these rules.
"""
from __future__ import annotations

import os
import shutil
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .db import (BackupRecord, Escalation, KillEvent, Order, Trade, as_utc, audit, health, kv_get, kv_set,
                 session_scope, utcnow)
from .settings import get_settings


@dataclass(frozen=True)
class Criterion:
    id: str
    level: str
    recovery: str
    description: str
    warning_threshold: str


KILL_CRITERIA: list[Criterion] = [
    Criterion("wrong_environment", "shutdown", "manual (fix configuration and redeploy)",
              "Trading endpoint is not the paper endpoint, account is not a paper account, or API key rejected",
              "Any occurrence"),
    Criterion("database_corruption", "shutdown", "manual (restore verified backup)",
              "SQLite integrity_check fails", "Any occurrence"),
    Criterion("manual_kill_switch", "pause_entries", "manual (unset KILL_SWITCH env or email 'resume trading')",
              "Operator kill switch engaged (KILL_SWITCH env var or 'pause trading' email)", "—"),
    Criterion("reconciliation_mismatch", "pause_entries", "auto when Alpaca and internal quantities agree",
              "Alpaca positions do not match internal trade records", "Any unexplained mismatch"),
    Criterion("position_limit_breach", "pause_entries", "auto when every position ≤ 10% of equity",
              "Any held position exceeds the 10% hard limit (e.g. after price moves)", "Warning at > 8%"),
    Criterion("cash_reserve_breach", "pause_entries", "auto when cash ≥ reserve",
              "Cash below the configured minimum reserve", "Warning within 2 pts of the reserve"),
    Criterion("excessive_loss", "pause_entries", "auto next session (daily) / manual (drawdown)",
              "Daily loss ≥ daily limit or drawdown ≥ max drawdown", "Warning at 50% of either limit"),
    Criterion("failed_mandatory_exit", "pause_entries", "manual (email 'resume trading' after the position is closed)",
              "A position is still open 10+ minutes after its forced-exit deadline during market hours",
              "Warning at deadline"),
    Criterion("repeated_order_failures", "pause_entries", "manual",
              "3 or more order rejections/unknown outcomes within 30 minutes", "Warning at 2"),
    Criterion("stale_data", "pause_entries", "auto when data refreshes",
              "No successful Alpaca sync for 10 minutes or no news retrieval for 30 minutes during market hours",
              "Warning at half the window"),
]
CRIT = {c.id: c for c in KILL_CRITERIA}


def raise_escalation(s: Session, kind: str, severity: str, message: str, entity_type: str | None = None,
                     entity_id: str | None = None) -> None:
    existing = s.execute(select(Escalation).where(Escalation.kind == kind).where(Escalation.status == "open")
                         .where(Escalation.entity_id == entity_id)).scalars().first()
    if existing:
        return
    s.add(Escalation(kind=kind, severity=severity, message=message[:2000], entity_type=entity_type, entity_id=entity_id))
    audit(s, "system", "escalation_raised", {"kind": kind, "severity": severity, "message": message[:300]}, "warning",
          entity_type, entity_id)


def resolve_escalations(s: Session, kind: str, resolution: str) -> None:
    for e in s.execute(select(Escalation).where(Escalation.kind == kind).where(Escalation.status == "open")).scalars():
        e.status, e.resolution, e.resolved_at = "resolved", resolution, utcnow()


def active_kills(s: Session) -> dict:
    return kv_get(s, "kill_state", {}) or {}


def set_kill(s: Session, criterion: str, triggered: bool, detail: str) -> None:
    state = active_kills(s)
    was = criterion in state
    if triggered and not was:
        state[criterion] = {"level": CRIT[criterion].level, "detail": detail[:500], "since": utcnow().isoformat()}
        s.add(KillEvent(criterion=criterion, level=CRIT[criterion].level, state="triggered", detail=detail[:2000]))
        health(s, "kill_criteria", "error", f"{criterion} triggered ({CRIT[criterion].level}): {detail[:300]}")
        raise_escalation(s, f"kill:{criterion}", "critical" if CRIT[criterion].level == "shutdown" else "high", detail)
    elif triggered and was:
        state[criterion]["detail"] = detail[:500]
    elif not triggered and was:
        state.pop(criterion)
        s.add(KillEvent(criterion=criterion, level=CRIT[criterion].level, state="cleared", detail=detail[:2000]))
        health(s, "kill_criteria", "ok", f"{criterion} cleared: {detail[:300]}")
        resolve_escalations(s, f"kill:{criterion}", detail)
    kv_set(s, "kill_state", state)


def manual_criteria_reset(s: Session, actor: str) -> list[str]:
    """Clear manual-recovery criteria after an authenticated resume instruction; auto checks re-run next cycle."""
    state = active_kills(s)
    cleared = [k for k in list(state) if CRIT[k].recovery.startswith("manual") and k not in ("wrong_environment",
                                                                                             "database_corruption")]
    for k in cleared:
        set_kill(s, k, False, f"Manually reset by {actor}")
    return cleared


def set_warning(s: Session, key: str, on: bool, detail: str) -> None:
    w = kv_get(s, "warnings", {}) or {}
    if on:
        w[key] = {"detail": detail, "since": w.get(key, {}).get("since", utcnow().isoformat())}
    else:
        w.pop(key, None)
    kv_set(s, "warnings", w)


def evaluate_kill_criteria(engine, account: dict | None, positions: list[dict], market_open: bool) -> dict:
    """Run every automatic criterion. Called each trading cycle."""
    st = get_settings()
    cfg = engine._cfg()
    now = utcnow()
    with session_scope() as s:
        set_kill(s, "wrong_environment", not engine.safety_ok, "Paper safety check failed" if not engine.safety_ok
                 else "Paper safety check passing")
        ks = os.environ.get("KILL_SWITCH", "").strip().lower() in ("1", "true", "entries", "on")
        if ks or "manual_kill_switch" in active_kills(s):
            if ks:
                set_kill(s, "manual_kill_switch", True, "KILL_SWITCH environment variable is set")
        recon = kv_get(s, "reconciliation_issue")
        set_kill(s, "reconciliation_mismatch", bool(recon), recon or "Positions reconciled")
        if account:
            eq = float(account.get("equity") or 0)
            cash = float(account.get("cash") or 0)
            last = float(account.get("last_equity") or eq)
            peak = max(float(kv_get(s, "peak_equity", 0) or 0), eq, 100_000.0)
            biggest = max([float(p.get("market_value") or 0) / eq * 100 for p in positions] or [0]) if eq else 0
            set_kill(s, "position_limit_breach", biggest > 10.0, f"Largest position {biggest:.2f}% of equity")
            set_warning(s, "position_concentration", biggest > 8.0, f"Largest position {biggest:.2f}% of equity")
            cash_pct = cash / eq * 100 if eq else 0
            set_kill(s, "cash_reserve_breach", eq > 0 and cash_pct < cfg.cash_reserve_pct,
                     f"Cash {cash_pct:.1f}% vs reserve {cfg.cash_reserve_pct}%")
            set_warning(s, "cash_near_reserve", eq > 0 and cash_pct < cfg.cash_reserve_pct + 2, f"Cash {cash_pct:.1f}%")
            day = (eq - last) / last * 100 if last else 0
            dd = (eq - peak) / peak * 100
            bad = day <= -cfg.daily_loss_limit_pct or dd <= -cfg.max_drawdown_pct
            set_kill(s, "excessive_loss", bad, f"Day {day:+.2f}% (limit -{cfg.daily_loss_limit_pct}%), drawdown "
                     f"{dd:+.2f}% (limit -{cfg.max_drawdown_pct}%)")
            set_warning(s, "loss_warning", day <= -cfg.daily_loss_limit_pct / 2 or dd <= -cfg.max_drawdown_pct / 2,
                        f"Day {day:+.2f}%, drawdown {dd:+.2f}%")
        # failed mandatory exit
        if market_open:
            late = s.execute(select(Trade).where(Trade.status.in_(["open", "exit_pending"]))
                             .where(Trade.exit_deadline.is_not(None))).scalars().all()
            overdue = [t for t in late if now > as_utc(t.exit_deadline) + timedelta(minutes=10)]
            if overdue:
                set_kill(s, "failed_mandatory_exit", True, ", ".join(f"{t.symbol} (deadline {as_utc(t.exit_deadline):%H:%M} UTC)"
                                                                    for t in overdue))
            set_warning(s, "exit_deadline_reached", any(now > as_utc(t.exit_deadline) for t in late),
                        "A position has reached its exit deadline")
        # repeated order failures
        n_fail = s.execute(select(func.count()).select_from(Order).where(Order.status.in_(["rejected", "not_submitted"]))
                           .where(Order.updated_at >= now - timedelta(minutes=30))).scalar_one()
        if n_fail >= 3:
            set_kill(s, "repeated_order_failures", True, f"{n_fail} failed orders in 30 minutes")
        set_warning(s, "order_failures", n_fail >= 2, f"{n_fail} failed orders in 30 minutes")
        # stale data
        if market_open and engine.broker is not None:
            last_sync = kv_get(s, "last_success:alpaca_sync")
            last_news = kv_get(s, "last_success:news")
            sync_age = (now - datetime.fromisoformat(last_sync)).total_seconds() / 60 if last_sync else 1e9
            news_age = (now - datetime.fromisoformat(last_news)).total_seconds() / 60 if last_news else 1e9
            set_kill(s, "stale_data", sync_age > 10 or news_age > 30,
                     f"Alpaca sync {sync_age:.0f} min ago, news {news_age:.0f} min ago")
        return active_kills(s)


def entry_block_reasons(s: Session) -> list[str]:
    return [f"Kill criterion '{k}' ({v['level']}): {v['detail']}" for k, v in active_kills(s).items()]


def orders_allowed(s: Session) -> bool:
    return not any(v["level"] == "shutdown" for v in active_kills(s).values())


# ---------------------------------------------------------------- backups
def backup_dir() -> str:
    url = get_settings().database_url
    path = url.replace("sqlite:///", "", 1)
    return os.path.join(os.path.dirname(os.path.abspath(path)), "backups")


def integrity_ok() -> tuple[bool, str]:
    url = get_settings().database_url
    if not url.startswith("sqlite"):
        return True, "Not SQLite — integrity handled by the managed database"
    path = url.replace("sqlite:///", "", 1)
    try:
        with sqlite3.connect(path) as c:
            r = c.execute("PRAGMA quick_check").fetchone()[0]
        return r == "ok", r
    except Exception as e:  # noqa: BLE001
        return False, f"{type(e).__name__}: {e}"


KEY_TABLES = ["news_events", "trades", "orders", "fills", "config_history", "audit_log", "credibility_history",
              "incoming_emails", "email_reports"]


def create_and_verify_backup(keep: int = 12) -> dict:
    """Online SQLite backup + restore test: open the copy, integrity-check it, compare row counts."""
    url = get_settings().database_url
    if not url.startswith("sqlite"):
        return {"status": "skipped", "reason": "non-SQLite database: use provider backups"}
    src_path = url.replace("sqlite:///", "", 1)
    os.makedirs(backup_dir(), exist_ok=True)
    stamp = utcnow().strftime("%Y%m%dT%H%M%SZ")
    dest = os.path.join(backup_dir(), f"anchorline-{stamp}.db")
    with sqlite3.connect(src_path) as src, sqlite3.connect(dest) as dst:
        src.backup(dst)
        live_counts = {t: src.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in KEY_TABLES}
    # Restore test on a separate copy (never on the live DB)
    test_path = dest + ".restoretest"
    shutil.copyfile(dest, test_path)
    try:
        with sqlite3.connect(test_path) as t:
            check = t.execute("PRAGMA integrity_check").fetchone()[0]
            restored = {tb: t.execute(f"SELECT COUNT(*) FROM {tb}").fetchone()[0] for tb in KEY_TABLES}
        verified = check == "ok" and all(restored[k] >= live_counts[k] for k in KEY_TABLES)
    finally:
        os.remove(test_path)
    result = {"integrity": check, "live_counts": live_counts, "restored_counts": restored, "verified": verified}
    with session_scope() as s:
        s.add(BackupRecord(path=dest, size_bytes=os.path.getsize(dest), status="verified" if verified else "failed",
                           restore_test=result))
        if not verified:
            health(s, "backup", "error", f"Backup restore test failed: {check}")
            raise_escalation(s, "backup_failed", "high", f"Backup restore test failed: {check}")
        else:
            kv_set(s, "last_success:backup", utcnow().isoformat())
    files = sorted(f for f in os.listdir(backup_dir()) if f.startswith("anchorline-") and f.endswith(".db"))
    for old in files[:-keep]:
        os.remove(os.path.join(backup_dir(), old))
    return {"path": os.path.basename(dest), **result}
