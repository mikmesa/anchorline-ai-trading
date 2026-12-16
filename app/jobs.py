"""Autonomous scheduler. In-process APScheduler + DB-backed job locks + execution log."""
from __future__ import annotations

import json
import logging
import os
import socket
import traceback
from datetime import datetime, timedelta, timezone

from apscheduler.schedulers.background import BackgroundScheduler

from . import settings as S
from .broker import scrub
from .commands import poll_inbox
from .costs import record_daily_fixed_costs
from .db import (JobLock, SchedulerExecution, as_utc, audit, health, kv_get, kv_set, mark_success, session_scope,
                 utcnow)
from .emailer import deliver_report
from .engine import Engine
from .market_calendar import IST, NY

log = logging.getLogger("anchorline.jobs")
HOLDER = f"{socket.gethostname()}:{os.getpid()}"
REPORT_LEAD_MINUTES = 50   # pre-market report target: 50 min before the regular open (from Alpaca's calendar)


def acquire(name: str, lease_s: int) -> bool:
    now = utcnow()
    with session_scope() as s:
        lock = s.get(JobLock, name)
        if lock and as_utc(lock.expires_at) > now and lock.holder != HOLDER:
            return False
        if lock and as_utc(lock.expires_at) > now and lock.holder == HOLDER:
            return False   # still running in this process
        if lock is None:
            s.add(JobLock(name=name, holder=HOLDER, expires_at=now + timedelta(seconds=lease_s)))
        else:
            lock.holder, lock.expires_at = HOLDER, now + timedelta(seconds=lease_s)
    return True


def release(name: str) -> None:
    with session_scope() as s:
        lock = s.get(JobLock, name)
        if lock and lock.holder == HOLDER:
            lock.expires_at = utcnow() - timedelta(seconds=1)


def run_job(name: str, fn, lease_s: int = 300):
    if not acquire(name, lease_s):
        return {"skipped": "lock held"}
    with session_scope() as s:
        ex = SchedulerExecution(job=name, status="running")
        s.add(ex)
        s.flush()
        ex_id = ex.id
    status, detail = "ok", ""
    try:
        result = fn()
        detail = str(result)[:2000]
        return result
    except Exception as e:  # noqa: BLE001
        status = "error"
        detail = scrub(f"{type(e).__name__}: {e}\n{traceback.format_exc()[-1500:]}", S.get_settings())
        log.error("job %s failed: %s", name, detail[:300])
        with session_scope() as s:
            health(s, f"job:{name}", "error", detail[:500])
        return {"error": detail[:300]}
    finally:
        with session_scope() as s:
            ex = s.get(SchedulerExecution, ex_id)
            ex.status, ex.finished_at, ex.detail = status, utcnow(), detail
            if status == "ok":
                mark_success(s, f"job:{name}")
        release(name)


class Runtime:
    def __init__(self, engine: Engine, settings: S.Settings):
        self.engine = engine
        self.settings = settings
        self.scheduler: BackgroundScheduler | None = None

    # ---------------------------------------------------------------- jobs
    def job_trading_cycle(self):
        return self.engine.trading_cycle()

    def job_analyse(self):
        return {"analysed": self.engine.analyse_new_events()}

    def job_news(self, feeds):
        return self.engine.ingest_news(feeds)

    def job_email_poll(self):
        return poll_inbox(self.settings)

    def job_snapshot(self):
        acct = self.engine.snapshot() if self.engine.broker else None
        with session_scope() as s:
            record_daily_fixed_costs(s, self.settings)
        return {"equity": (acct or {}).get("equity")}

    def job_heartbeat(self):
        with session_scope() as s:
            mark_success(s, "scheduler_heartbeat")
        if self.engine.broker is None:
            return {"alive": True, "safety_recheck": self.engine.recheck_safety()}
        return "alive"

    def job_reports(self):
        now = utcnow()
        cal = None
        try:
            cal = self.engine.calendar()
        except Exception as e:  # noqa: BLE001
            with session_scope() as s:
                health(s, "calendar", "degraded", scrub(f"Calendar unavailable: {e}", self.settings))
        today = now.astimezone(NY).date()
        out = {}
        # Daily pre-market report
        if S.PILOT_START <= today <= S.PILOT_END:
            if cal is not None:
                sess = cal.session(today)
                target = sess.open_utc - timedelta(minutes=REPORT_LEAD_MINUTES) if sess else None
            else:
                # Calendar unavailable (no broker): weekdays, 50 min before the standard 09:30 ET open.
                target = (datetime.combine(today, datetime.min.time(), NY).replace(hour=8, minute=40).astimezone(timezone.utc)
                          if today.weekday() < 5 else None)
            if target and now >= target:
                out["daily"] = self._deliver(f"daily:{today.isoformat()}", "daily", today, now > target + timedelta(minutes=10), target)
        # Final pilot summary after the last pilot session closes
        fs = self.engine.final_pilot_session() if cal else None
        final_after = (fs.close_utc + timedelta(minutes=30)) if fs else \
            datetime.combine(S.PILOT_END, datetime.min.time(), NY).replace(hour=16, minute=30).astimezone(timezone.utc)
        if now >= final_after:
            out["final"] = self._deliver("final", "final", S.PILOT_END, False, final_after)
        return out

    def _deliver(self, key, kind, day, catch_up, target):
        with session_scope() as s:
            from .db import EmailReport
            from sqlalchemy import select
            row = s.execute(select(EmailReport).where(EmailReport.report_key == key)).scalar_one_or_none()
            if row and row.status == "sent":
                return "already sent"
            if row and row.attempts >= 12:
                return "max attempts reached"
            if row and as_utc(row.created_at) and utcnow() - as_utc(row.created_at) < timedelta(minutes=10 * row.attempts):
                return "backoff"
            r = deliver_report(s, self.settings, key, kind, day, catch_up, target)
            if r.status == "sent":
                mark_success(s, "report")
                audit(s, "scheduler", "report_sent", {"key": key, "provider": r.provider_response}, "ok", "email_report", r.id)
            else:
                health(s, "email", "degraded", f"Report {key} not sent: {r.provider_response}")
            return r.status

    def job_backup(self):
        from .safety_state import create_and_verify_backup
        return create_and_verify_backup()

    def job_daily_review(self):
        """Daily operational review (IST date). Idempotent per day; refreshed until the day ends."""
        from .assessment import daily_review
        from .db import DailyReview
        from sqlalchemy import select
        day = utcnow().astimezone(IST).date().isoformat()
        with session_scope() as s:
            r = daily_review(s, day)
            row = s.execute(select(DailyReview).where(DailyReview.review_date == day)).scalar_one_or_none()
            if row is None:
                row = DailyReview(review_date=day)
                s.add(row)
            row.operational = json.loads(json.dumps(r["operational"], default=str))
            row.financial = json.loads(json.dumps(r["financial"], default=str))
            row.findings = r["findings"]
        return {"day": day, "findings": len(r["findings"])}

    def job_evaluation(self):
        from .evaluation import run_suite
        res = run_suite(trigger="startup")
        with session_scope() as s:
            if res["critical_failed"]:
                from .safety_state import raise_escalation
                raise_escalation(s, "evaluation_critical_failure", "critical",
                                 f"{res['critical_failed']} critical evaluation case(s) failed at startup")
            audit(s, "system", "evaluation_run", {k: res[k] for k in ("total", "passed", "failed", "critical_failed",
                                                                      "deterministic")},
                  "ok" if not res["failed"] else "warning")
        return {k: res[k] for k in ("total", "passed", "failed", "critical_failed")}

    def job_eod(self):
        if self.engine.broker is None:
            return "no broker"
        cal = self.engine.calendar()
        now = utcnow()
        today = now.astimezone(NY).date()
        sess = cal.session(today) if cal else None
        if not sess or now < sess.close_utc + timedelta(minutes=10):
            return "not yet"
        with session_scope() as s:
            if kv_get(s, f"eod_done:{today}"):
                return "done"
        res = {"orders": self.engine.reconcile_orders(), "fills": self.engine.sync_fills(),
               "positions": self.engine.reconcile_positions()}
        self.engine.snapshot()
        with session_scope() as s:
            kv_set(s, f"eod_done:{today}", utcnow().isoformat())
            audit(s, "scheduler", "end_of_day_reconciliation", res)
        return res

    # ------------------------------------------------------------- startup
    def recover(self):
        """On restart: load config, reconcile with Alpaca, detect missed jobs, catch up reports. Never replays orders."""
        with session_scope() as s:
            last = kv_get(s, "last_success:scheduler_heartbeat")
            if last:
                gap = utcnow() - datetime.fromisoformat(last)
                if gap > timedelta(minutes=5):
                    health(s, "scheduler", "info", f"Restart detected; scheduler was idle for {gap}. Running recovery.")
            audit(s, "system", "startup_recovery", {"last_heartbeat": last})
        run_job("snapshot", self.job_snapshot)
        run_job("evaluation", self.job_evaluation)
        if self.engine.broker:
            run_job("startup_reconcile", lambda: {"orders": self.engine.reconcile_orders(),
                                                  "positions": self.engine.reconcile_positions()})

    def job_table(self) -> list[tuple[str, object, int, int]]:
        """(name, function, interval seconds, first-run delay). Order = priority when run from a cron tick:
        safety-relevant work (exits, reconciliation) first, then reporting and instructions, then research."""
        return [
            ("heartbeat", self.job_heartbeat, 60, 1),
            ("trading_cycle", self.job_trading_cycle, 60, 60),
            ("reports", self.job_reports, 60, 50),
            ("email_poll", self.job_email_poll, 60, 20),
            ("analyse_events", self.job_analyse, 60, 40),
            ("news_alpaca", lambda: self.job_news(["alpaca_news"]), 120, 5),
            ("news_filings_wires", lambda: self.job_news(["sec_8k", "globenewswire", "prnewswire", "businesswire"]), 300, 15),
            ("news_macro", lambda: self.job_news(["federal_reserve", "bls"]), 1800, 30),
            ("snapshot_costs_health", self.job_snapshot, 300, 10),
            ("end_of_day", self.job_eod, 600, 90),
            ("backup", self.job_backup, 6 * 3600, 120),
            ("daily_review", self.job_daily_review, 3600, 150),
            ("evaluation", self.job_evaluation, 24 * 3600, 0),
        ]

    def run_due(self, budget_s: float = 40.0) -> dict:
        """Serverless scheduling: run every job whose interval has elapsed, within a time budget.
        Jobs that do not fit are deferred to the next tick (never dropped silently: reported in the result)."""
        import time as _t
        from sqlalchemy import func, select
        started, out = _t.monotonic(), {}
        now = utcnow()
        for name, fn, every, _delay in self.job_table():
            with session_scope() as s:
                last = s.execute(select(func.max(SchedulerExecution.started_at))
                                 .where(SchedulerExecution.job == name)).scalar_one_or_none()
            if last is not None and (now - as_utc(last)).total_seconds() < every - 15:
                continue
            if _t.monotonic() - started > budget_s:
                out[name] = "deferred to next tick (time budget)"
                continue
            res = run_job(name, fn)
            out[name] = str(res)[:200]
        return out

    def start(self):
        self.scheduler = BackgroundScheduler(timezone="UTC", job_defaults={"coalesce": True, "max_instances": 1,
                                                                          "misfire_grace_time": 120})
        sch, now = self.scheduler, utcnow()
        def add(name, fn, seconds, delay):
            sch.add_job(lambda: run_job(name, fn), "interval", seconds=seconds, id=name,
                        next_run_time=now + timedelta(seconds=delay))
        for name, fn, every, delay in self.job_table():
            if name != "evaluation":          # runs at startup via recover()
                add(name, fn, every, delay)
        sch.start()
        with session_scope() as s:
            kv_set(s, "scheduler_started_at", utcnow().isoformat())
        return sch

    def next_runs(self) -> list[dict]:
        if not self.scheduler:
            return []
        return [{"job": j.id, "next_run": j.next_run_time} for j in self.scheduler.get_jobs()]
