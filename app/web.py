"""FastAPI application: role-based dashboard (admin / family / owner), health and JSON APIs."""
from __future__ import annotations

import hashlib
import hmac
import logging
import os
import secrets
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import Depends, FastAPI, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import select
from starlette.middleware.sessions import SessionMiddleware

from . import settings as S
from .costs import cost_summary
from .db import (AuditLog, BackupRecord, ConfigHistory, CredibilityHistory, DailyReview, EmailInstruction, EmailReport,
                 Escalation, EvalResult, EvalRun, ExplanationFeedback, Fill, IncomingEmail, KillEvent, LearningRecord,
                 NewsEvent, NewsSource, Order, PortfolioSnapshot, SourcePoll, Trade, TradeProposal, as_utc, init_db,
                 kv_get, session_scope, utcnow)
from .market_calendar import fmt_both, fmt_ist, fmt_ny
from .metrics import last_successes, portfolio, recent_health, rejection_summary, scheduler_status, trade_counts
from .runtime_config import LABELS, load_config
from .scoring import METHODOLOGY, WEIGHTS

log = logging.getLogger("anchorline.web")
BASE = Path(__file__).parent
templates = Jinja2Templates(directory=str(BASE / "templates"))
templates.env.filters["money"] = lambda v: "—" if v is None else (f"-${abs(float(v)):,.2f}" if float(v) < 0 else f"${float(v):,.2f}")
templates.env.filters["pct"] = lambda v, d=2: "—" if v is None else f"{float(v):+.{d}f}%"
templates.env.filters["ist"] = fmt_ist
templates.env.filters["ny"] = fmt_ny
templates.env.filters["both"] = fmt_both
templates.env.filters["num"] = lambda v, d=0: "—" if v is None else f"{float(v):,.{d}f}"


def _iso_dt(v):
    if not v:
        return None
    if isinstance(v, datetime):
        return v
    try:
        return datetime.fromisoformat(str(v))
    except ValueError:
        return None


templates.env.filters["isodt"] = _iso_dt
# Time filters accept datetimes or ISO strings (KV values are stored as ISO text).
for _name, _fn in (("ist", fmt_ist), ("ny", fmt_ny), ("both", fmt_both)):
    templates.env.filters[_name] = (lambda f: lambda v, *a, **k: f(_iso_dt(v), *a, **k) if isinstance(v, str) else f(v, *a, **k))(_fn)

RUNTIME = {"engine": None, "runtime": None, "started_at": utcnow()}


# ---------------------------------------------------------------- auth
class Users:
    def __init__(self, settings: S.Settings):
        self.users: dict[str, tuple[str, bytes, bytes]] = {}
        for role in ("admin", "family", "owner"):
            u, p = getattr(settings, f"{role}_username"), getattr(settings, f"{role}_password")
            if u and p:
                salt = secrets.token_bytes(16)
                self.users[u] = (role, salt, hashlib.scrypt(p.encode(), salt=salt, n=2**14, r=8, p=1))

    def verify(self, username: str, password: str) -> str | None:
        rec = self.users.get(username)
        if not rec:
            hashlib.scrypt(b"x", salt=b"0" * 16, n=2**14, r=8, p=1)   # constant-ish timing
            return None
        role, salt, digest = rec
        ok = hmac.compare_digest(hashlib.scrypt(password.encode(), salt=salt, n=2**14, r=8, p=1), digest)
        return role if ok else None


_attempts: dict[str, list[float]] = defaultdict(list)


def require(*roles: str):
    def dep(request: Request) -> str:
        role = request.session.get("role")
        if role not in roles:
            if request.url.path.startswith("/api/"):
                raise HTTPException(403, "forbidden")
            raise HTTPException(303, headers={"Location": "/login"})
        return role
    return dep


def viewer(*roles: str):
    """Read-only page access: signed-in roles, or the redacted public assessment view when enabled."""
    def dep(request: Request) -> str:
        role = request.session.get("role")
        if role in roles:
            request.state.role = role
            return role
        if S.get_settings().public_assessment and request.method == "GET":
            request.state.role = "public"
            return "public"
        raise HTTPException(303, headers={"Location": "/login"})
    return dep


def _redact_email(e):
    authorised = bool(e.authorised)
    return {"received_at": e.received_at, "sender": e.sender if authorised else "[redacted: non-authorised sender]",
            "subject": e.subject if authorised else "[redacted]", "authorised": authorised, "auth_detail":
            e.auth_detail if authorised else "Rejected sender (details redacted in public view)",
            "classification": e.classification, "decision": e.decision,
            "decision_detail": (e.decision_detail or "") if authorised else "", "reply_status": e.reply_status}


def _redact_audit(r):
    detail = dict(r.detail or {}) if isinstance(r.detail, dict) else {"detail": str(r.detail)[:200]}
    for k in ("ip", "sender", "from", "username"):
        if k in detail:
            detail[k] = "[redacted]"
    actor = "user:[redacted]" if (r.actor or "").startswith("user:") else r.actor
    return {"created_at": r.created_at, "actor": actor, "action": r.action, "status": r.status,
            "entity_type": r.entity_type, "entity_id": r.entity_id, "detail": detail}


def create_app(start_background: bool = True) -> FastAPI:
    settings = S.get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_db()
        if start_background and settings.serverless:
            pass   # no background threads on serverless hosts; the runtime is created on the first cron tick
        elif start_background:
            from .engine import Engine
            from .jobs import Runtime
            eng = Engine.create(settings)
            rt = Runtime(eng, settings)
            RUNTIME.update(engine=eng, runtime=rt)
            rt.recover()
            if settings.scheduler_enabled:
                rt.start()
        yield
        rt = RUNTIME.get("runtime")
        if rt and rt.scheduler:
            rt.scheduler.shutdown(wait=False)

    if settings.serverless:
        if os.environ.get("VERCEL") == "1" and settings.database_url.startswith("sqlite"):
            raise RuntimeError("Serverless deployment needs a persistent database: set DATABASE_URL to the Neon "
                               "Postgres connection string (Vercel → Storage → Neon). A local SQLite file would be "
                               "lost between requests.")
        init_db()
    app = FastAPI(title="Anchorline Capital — AI Trading (PAPER)", lifespan=lifespan, docs_url=None, redoc_url=None,
                  openapi_url=None)
    secret = settings.session_secret or secrets.token_hex(32)
    app.add_middleware(SessionMiddleware, secret_key=secret, same_site="lax", https_only=bool(settings.public_url),
                       max_age=12 * 3600, session_cookie="al_session")
    users = Users(settings)

    @app.middleware("http")
    async def security_headers(request: Request, call_next):
        resp = await call_next(request)
        resp.headers["X-Content-Type-Options"] = "nosniff"
        resp.headers["X-Frame-Options"] = "DENY"
        resp.headers["Referrer-Policy"] = "no-referrer"
        resp.headers["Cache-Control"] = "no-store"
        return resp

    @app.exception_handler(HTTPException)
    async def http_exc(request: Request, exc: HTTPException):
        if exc.status_code == 303:
            return RedirectResponse(exc.headers["Location"], 303)
        return JSONResponse({"detail": exc.detail}, exc.status_code)

    def ctx(request: Request, **kw):
        with session_scope() as s:
            safety = kv_get(s, "safety_check") or {}
        role = getattr(request.state, "role", None) or request.session.get("role")
        return {"request": request, "role": role, "public": role == "public", "user": request.session.get("user"),
                "safety": safety, "now": utcnow(), "settings_family_label": settings.family_label, **kw}

    # ------------------------------------------------------------ public
    @app.get("/health")
    def health_ep():
        with session_scope() as s:
            ls = last_successes(s)
            safety = kv_get(s, "safety_check") or {}
        rt = RUNTIME.get("runtime")
        hb = _iso_dt(ls.get("scheduler_heartbeat"))
        alive = bool(hb and utcnow() - hb < timedelta(minutes=3))
        return {"status": "ok" if alive or not settings.scheduler_enabled else "degraded", "paper_trading_only": True,
                "trading_endpoint": S.APPROVED_TRADING_URL, "trading_enabled": bool(safety.get("ok")),
                "scheduler_running": (alive if settings.serverless else bool(rt and rt.scheduler and rt.scheduler.running)),
                "scheduler_mode": "cron tick every minute" if settings.serverless else "in-process",
                "scheduler_heartbeat": ls.get("scheduler_heartbeat"), "last_success": ls,
                "uptime_seconds": int((utcnow() - RUNTIME["started_at"]).total_seconds()),
                "server_time_utc": utcnow().isoformat()}

    @app.get("/heartbeat")
    def heartbeat():
        return {"alive": True, "time_utc": utcnow().isoformat()}

    @app.get("/login", response_class=HTMLResponse)
    def login_page(request: Request, error: str | None = None):
        return templates.TemplateResponse(request, "login.html", ctx(request, error=error,
                                          configured=bool(users.users)))

    @app.post("/login")
    def login(request: Request, username: str = Form(...), password: str = Form(...)):
        ip = request.client.host if request.client else "?"
        now = time.time()
        _attempts[ip] = [t for t in _attempts[ip] if now - t < 300]
        if len(_attempts[ip]) >= 10:
            return RedirectResponse("/login?error=Too+many+attempts.+Try+again+in+5+minutes.", 303)
        role = users.verify(username.strip(), password)
        with session_scope() as s:
            from .db import audit
            audit(s, f"user:{username[:40]}", "login", {"ip": ip}, "ok" if role else "rejected")
        if not role:
            _attempts[ip].append(now)
            return RedirectResponse("/login?error=Invalid+username+or+password", 303)
        request.session.clear()
        request.session.update(role=role, user=username.strip())
        return RedirectResponse({"admin": "/admin", "family": "/family", "owner": "/owner"}[role], 303)

    @app.get("/logout")
    def logout(request: Request):
        request.session.clear()
        return RedirectResponse("/login", 303)

    @app.get("/")
    def root(request: Request):
        role = request.session.get("role")
        if role or not settings.public_assessment:
            return RedirectResponse({"admin": "/admin", "family": "/family", "owner": "/owner"}.get(role, "/login"), 303)
        request.state.role = "public"
        from .assessment import THREE_PS, measurement
        with session_scope() as s:
            m = measurement(s)
            return templates.TemplateResponse(request, "landing.html", ctx(
                request, m=m, ps=THREE_PS, p=portfolio(s), c=trade_counts(s), activated=kv_get(s, "activated_at"),
                kills=kv_get(s, "kill_state") or {}, page="home"))

    # ------------------------------------------------------------ shared data
    def equity_series(s, scale: float = 1.0):
        rows = s.execute(select(PortfolioSnapshot).order_by(PortfolioSnapshot.created_at)).scalars().all()
        # thin to ≤ 400 points
        step = max(1, len(rows) // 400)
        rows = rows[::step] + ([rows[-1]] if rows and rows[-1] not in rows[::step] else [])
        return [{"t": as_utc(r.created_at).isoformat(), "equity": round(r.equity * scale, 2),
                 "cash": round(r.cash * scale, 2)} for r in rows]

    # ------------------------------------------------------------ admin
    @app.get("/admin", response_class=HTMLResponse)
    def admin(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            cfg, ver = load_config(s)
            data = dict(p=portfolio(s), c=trade_counts(s), ls=last_successes(s), cfg=cfg, cfg_version=ver,
                        open_trades=s.execute(select(Trade).where(Trade.status.in_(["open", "exit_pending", "pending_entry"]))
                                              .order_by(Trade.created_at.desc())).scalars().all(),
                        recent_trades=s.execute(select(Trade).where(Trade.status == "closed")
                                                .order_by(Trade.exit_filled_at.desc()).limit(10)).scalars().all(),
                        open_orders=s.execute(select(Order).where(Order.status.in_(
                            ["submitting", "unknown", "new", "accepted", "pending_new", "partially_filled"]))).scalars().all(),
                        series=equity_series(s), rejections=rejection_summary(s, utcnow() - timedelta(hours=24)),
                        costs=cost_summary(s), health=recent_health(s, 8), recon=kv_get(s, "reconciliation_issue"),
                        activated=kv_get(s, "activated_at"),
                        polls=s.execute(select(SourcePoll).order_by(SourcePoll.created_at.desc()).limit(14)).scalars().all())
            rt = RUNTIME.get("runtime")
            data["next_runs"] = rt.next_runs() if rt else []
            data["missing"] = settings.missing_inputs()
            data["llm"] = settings.llm_enabled
            return templates.TemplateResponse(request, "admin.html", ctx(request, **data, page="overview"))

    @app.get("/admin/trades", response_class=HTMLResponse)
    def admin_trades(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            trades = s.execute(select(Trade).order_by(Trade.created_at.desc())).scalars().all()
            events = {e.id: e for e in s.execute(select(NewsEvent).where(NewsEvent.id.in_([t.event_id for t in trades if t.event_id]))).scalars()}
            return templates.TemplateResponse(request, "admin_trades.html", ctx(request, trades=trades, events=events,
                                              c=trade_counts(s), page="trades"))

    @app.get("/admin/trade/{trade_id}", response_class=HTMLResponse)
    def admin_trade(request: Request, trade_id: str, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            t = s.get(Trade, trade_id)
            if not t:
                raise HTTPException(404, "trade not found")
            ev = s.get(NewsEvent, t.event_id) if t.event_id else None
            prop = s.get(TradeProposal, t.proposal_id) if t.proposal_id else None
            orders = s.execute(select(Order).where(Order.trade_id == t.id).order_by(Order.created_at)).scalars().all()
            fills = s.execute(select(Fill).where(Fill.trade_id == t.id).order_by(Fill.transaction_time)).scalars().all()
            cred = s.execute(select(CredibilityHistory).where(CredibilityHistory.trade_id == t.id)).scalars().all()
            related = []
            if ev and ev.ticker:
                related = s.execute(select(NewsEvent).where(NewsEvent.ticker == ev.ticker).where(NewsEvent.id != ev.id)
                                    .order_by(NewsEvent.published_at.desc()).limit(10)).scalars().all()
            lrec = s.execute(select(LearningRecord).where(LearningRecord.trade_id == t.id)).scalar_one_or_none()
            fb = s.execute(select(ExplanationFeedback).where(ExplanationFeedback.trade_id == t.id)).scalars().all()
            return templates.TemplateResponse(request, "admin_trade.html", ctx(
                request, t=t, ev=ev, prop=prop, orders=orders, fills=fills, cred=cred, related=related, lrec=lrec,
                fb=fb, page="trades"))

    @app.get("/admin/events", response_class=HTMLResponse)
    def admin_events(request: Request, status: str | None = None, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            q = select(NewsEvent).order_by(NewsEvent.first_seen_at.desc()).limit(300)
            if status:
                q = q.where(NewsEvent.status == status)
            events = s.execute(q).scalars().all()
            return templates.TemplateResponse(request, "admin_events.html", ctx(
                request, events=events, status=status, rejections=rejection_summary(s, utcnow() - timedelta(days=7)),
                page="events"))

    @app.get("/admin/proposals", response_class=HTMLResponse)
    def admin_proposals(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            props = s.execute(select(TradeProposal).order_by(TradeProposal.created_at.desc()).limit(300)).scalars().all()
            events = {e.id: e for e in s.execute(select(NewsEvent).where(NewsEvent.id.in_([p.event_id for p in props]))).scalars()}
            return templates.TemplateResponse(request, "admin_proposals.html", ctx(request, props=props, events=events,
                                              page="proposals", weights=WEIGHTS, methodology=METHODOLOGY))

    @app.get("/admin/orders", response_class=HTMLResponse)
    def admin_orders(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            orders = s.execute(select(Order).order_by(Order.created_at.desc()).limit(500)).scalars().all()
            fills = s.execute(select(Fill).order_by(Fill.transaction_time.desc()).limit(500)).scalars().all()
            return templates.TemplateResponse(request, "admin_orders.html", ctx(request, orders=orders, fills=fills,
                                              page="orders"))

    @app.get("/admin/sources", response_class=HTMLResponse)
    def admin_sources(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            sources = s.execute(select(NewsSource).order_by(NewsSource.current_credibility.desc())).scalars().all()
            hist = s.execute(select(CredibilityHistory).order_by(CredibilityHistory.created_at.desc()).limit(200)).scalars().all()
            polls = s.execute(select(SourcePoll).order_by(SourcePoll.created_at.desc()).limit(60)).scalars().all()
            from .learning import MAX_STEP, NEUTRAL_BAND_PCT, PRIOR_K
            return templates.TemplateResponse(request, "admin_sources.html", ctx(
                request, sources=sources, hist=hist, polls=polls, k=PRIOR_K, step=MAX_STEP, band=NEUTRAL_BAND_PCT,
                page="sources"))

    @app.get("/admin/email", response_class=HTMLResponse)
    def admin_email(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            inc = s.execute(select(IncomingEmail).order_by(IncomingEmail.created_at.desc()).limit(200)).scalars().all()
            if role == "public":
                inc = [_redact_email(e) for e in inc]
            instr = s.execute(select(EmailInstruction).order_by(EmailInstruction.created_at.desc()).limit(200)).scalars().all()
            reports = s.execute(select(EmailReport).order_by(EmailReport.created_at.desc()).limit(50)).scalars().all()
            return templates.TemplateResponse(request, "admin_email.html", ctx(
                request, inc=inc, instr=instr, reports=reports, page="email",
                imap=settings.imap_configured, smtp=settings.smtp_configured,
                authorised=settings.authorised_command_sender, recipient=settings.email_recipient,
                sender=settings.email_sender or "(not configured)"))

    @app.get("/admin/report/{rid}", response_class=HTMLResponse)
    def admin_report(request: Request, rid: str, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            r = s.get(EmailReport, rid)
            if not r:
                raise HTTPException(404, "not found")
            return templates.TemplateResponse(request, "admin_report.html", ctx(request, r=r, page="email"))

    @app.get("/admin/config", response_class=HTMLResponse)
    def admin_config(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            cfg, ver = load_config(s)
            hist = s.execute(select(ConfigHistory).order_by(ConfigHistory.version.desc()).limit(100)).scalars().all()
            return templates.TemplateResponse(request, "admin_config.html", ctx(
                request, cfg=cfg.model_dump(), ver=ver, hist=hist, labels=LABELS, page="config",
                immutable={"Trading endpoint": S.APPROVED_TRADING_URL, "Hard max position": f"{S.HARD_MAX_POSITION_PCT}% of equity",
                           "Minimum cash reserve": f"{S.HARD_MIN_CASH_RESERVE_PCT}% of equity",
                           "Max holding period": f"{S.HARD_MAX_HOLDING_SESSIONS} US trading sessions (entry day = day 1)",
                           "Pilot window": f"{S.PILOT_START:%d %b} – {S.PILOT_END:%d %b %Y}",
                           "Leverage / margin / shorting / options": "Not permitted", "Audit trail": "Always on"}))

    @app.get("/admin/costs", response_class=HTMLResponse)
    def admin_costs(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            return templates.TemplateResponse(request, "admin_costs.html", ctx(request, costs=cost_summary(s),
                                              c=trade_counts(s), page="costs"))

    @app.get("/admin/system", response_class=HTMLResponse)
    def admin_system(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            rt = RUNTIME.get("runtime")
            return templates.TemplateResponse(request, "admin_system.html", ctx(
                request, ls=last_successes(s), jobs=scheduler_status(s), health=recent_health(s, 80),
                next_runs=rt.next_runs() if rt else [], missing=settings.missing_inputs(),
                safety_detail=kv_get(s, "safety_check") or {}, activated=kv_get(s, "activated_at"),
                recon=kv_get(s, "reconciliation_issue"), llm=settings.llm_enabled, llm_model=settings.llm_model,
                page="system"))

    @app.get("/admin/audit", response_class=HTMLResponse)
    def admin_audit(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            rows = s.execute(select(AuditLog).order_by(AuditLog.created_at.desc()).limit(500)).scalars().all()
            if role == "public":
                rows = [_redact_audit(r) for r in rows]
            return templates.TemplateResponse(request, "admin_audit.html", ctx(request, rows=rows, page="audit"))

    @app.get("/api/admin/status")
    def api_status(role: str = Depends(require("admin"))):
        with session_scope() as s:
            p = portfolio(s)
            p.pop("positions", None)
            return {"portfolio": p, "counts": trade_counts(s), "last_success": last_successes(s),
                    "config": load_config(s)[0].model_dump(), "reconciliation_issue": kv_get(s, "reconciliation_issue"),
                    "missing_inputs": settings.missing_inputs()}

    # ------------------------------------------------------------ family
    @app.get("/family", response_class=HTMLResponse)
    def family(request: Request, role: str = Depends(viewer("family", "admin"))):
        share = settings.family_share_pct / 100
        with session_scope() as s:
            p = portfolio(s)
            holdings = [{"symbol": x.get("symbol"), "value": float(x.get("market_value") or 0) * share,
                         "unrealized": float(x.get("unrealized_pl") or 0) * share,
                         "weight": (float(x.get("market_value") or 0) / p["equity"] * 100) if p["equity"] else 0}
                        for x in p["positions"]]
            fam = {"value": p["equity"] * share, "start": S.STARTING_CAPITAL * share, "pnl": p["pnl"] * share,
                   "return_pct": p["return_pct"], "cash": p["cash"] * share, "invested": p["invested"] * share,
                   "realized": p["realized"] * share, "unrealized": p["unrealized"] * share,
                   "cash_pct": p["cash_pct"], "exposure_pct": p["exposure_pct"], "available": p["available"]}
            return templates.TemplateResponse(request, "family.html", ctx(
                request, fam=fam, holdings=holdings, series=equity_series(s, share), share_pct=settings.family_share_pct,
                method=settings.family_allocation_method, label=settings.family_label, c=trade_counts(s)))

    # ------------------------------------------------------------ owner
    @app.get("/owner", response_class=HTMLResponse)
    def owner(request: Request, role: str = Depends(viewer("owner", "admin"))):
        with session_scope() as s:
            p = portfolio(s)
            decisions = s.execute(select(Trade).where(Trade.entry_qty > 0).order_by(Trade.created_at.desc()).limit(8)).scalars().all()
            events = {e.id: e for e in s.execute(select(NewsEvent).where(NewsEvent.id.in_([t.event_id for t in decisions if t.event_id]))).scalars()}
            return templates.TemplateResponse(request, "owner.html", ctx(
                request, p=p, c=trade_counts(s), decisions=decisions, events=events, series=equity_series(s),
                rejections=rejection_summary(s, utcnow() - timedelta(hours=24)), ls=last_successes(s)))

    # ------------------------------------------------------------ assessment pages (read-only)
    @app.get("/assessment", response_class=HTMLResponse)
    def assessment_page(request: Request, role: str = Depends(viewer("admin", "owner", "family"))):
        from .assessment import (OUTCOMES, THREE_PS, assumptions, baseline, kill_criteria_table, measurement,
                                 outcome_status)
        with session_scope() as s:
            m = measurement(s)
            return templates.TemplateResponse(request, "assessment.html", ctx(
                request, m=m, ps=THREE_PS, outcomes=dict(OUTCOMES), ostatus=outcome_status(s, m),
                assumptions=assumptions(s, m), base=baseline(s), kc=kill_criteria_table(),
                kills=kv_get(s, "kill_state") or {}, warnings=kv_get(s, "warnings") or {},
                cfg_hist=s.execute(select(ConfigHistory).order_by(ConfigHistory.version.desc()).limit(20)).scalars().all(),
                page="assessment"))

    @app.get("/assessment/trust", response_class=HTMLResponse)
    def trust_page(request: Request, role: str = Depends(viewer("admin", "owner", "family"))):
        from .assessment import measurement, trust_audit
        with session_scope() as s:
            return templates.TemplateResponse(request, "trust.html", ctx(
                request, dims=trust_audit(s, measurement(s)), page="trust"))

    @app.get("/assessment/governance", response_class=HTMLResponse)
    def governance_page(request: Request, role: str = Depends(viewer("admin", "owner", "family"))):
        from .assessment import DATA_FLOWS, SECURITY_CONTROLS
        from .evidence import EVIDENCE_RUBRIC, MAX_RESEARCH_ITERATIONS, MAX_SOURCE_QUERIES, RESEARCH_TIME_BUDGET_SECONDS
        return templates.TemplateResponse(request, "governance.html", ctx(
            request, flows=DATA_FLOWS, controls=SECURITY_CONTROLS, rubric=EVIDENCE_RUBRIC,
            limits=(MAX_RESEARCH_ITERATIONS, MAX_SOURCE_QUERIES, RESEARCH_TIME_BUDGET_SECONDS),
            llm=settings.llm_enabled, llm_budget=settings.llm_daily_budget_usd, page="governance"))

    @app.get("/assessment/review", response_class=HTMLResponse)
    def review_page(request: Request, role: str = Depends(viewer("admin", "owner", "family"))):
        from .assessment import daily_review
        with session_scope() as s:
            live = daily_review(s, utcnow().date().isoformat())
            past = s.execute(select(DailyReview).order_by(DailyReview.review_date.desc()).limit(10)).scalars().all()
            return templates.TemplateResponse(request, "review.html", ctx(request, live=live, past=past, page="review"))

    @app.get("/admin/evaluation", response_class=HTMLResponse)
    def evaluation_page(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            runs = s.execute(select(EvalRun).order_by(EvalRun.created_at.desc()).limit(10)).scalars().all()
            results = s.execute(select(EvalResult).where(EvalResult.run_id == runs[0].id)).scalars().all() if runs else []
            order = {"critical": 0, "high": 1, "medium": 2, "low": 3}
            results = sorted(results, key=lambda r: (r.passed, order.get(r.severity, 9), r.test_id))
            return templates.TemplateResponse(request, "admin_evaluation.html", ctx(
                request, runs=runs, results=results, page="evaluation"))

    @app.get("/admin/escalations", response_class=HTMLResponse)
    def escalations_page(request: Request, role: str = Depends(viewer("admin"))):
        from .assessment import kill_criteria_table
        with session_scope() as s:
            return templates.TemplateResponse(request, "admin_escalations.html", ctx(
                request, esc=s.execute(select(Escalation).order_by(Escalation.created_at.desc()).limit(200)).scalars().all(),
                kev=s.execute(select(KillEvent).order_by(KillEvent.created_at.desc()).limit(100)).scalars().all(),
                kills=kv_get(s, "kill_state") or {}, warnings=kv_get(s, "warnings") or {}, kc=kill_criteria_table(),
                backups=s.execute(select(BackupRecord).order_by(BackupRecord.created_at.desc()).limit(10)).scalars().all(),
                page="escalations"))

    @app.get("/admin/learning", response_class=HTMLResponse)
    def learning_page(request: Request, role: str = Depends(viewer("admin"))):
        with session_scope() as s:
            recs = s.execute(select(LearningRecord).order_by(LearningRecord.created_at.desc())).scalars().all()
            hist = s.execute(select(CredibilityHistory).order_by(CredibilityHistory.created_at.desc()).limit(100)).scalars().all()
            cats: dict = {}
            for r in recs:
                c = cats.setdefault(r.category or "unknown", {"n": 0, "correct": 0, "incorrect": 0, "neutral": 0})
                c["n"] += 1
                c[r.directional_accuracy] = c.get(r.directional_accuracy, 0) + 1
            from .learning import retrieve_adjustment
            for k in cats:
                cats[k]["adj"] = retrieve_adjustment(s, k, None)
            cfg_hist = s.execute(select(ConfigHistory).order_by(ConfigHistory.version.desc()).limit(20)).scalars().all()
            return templates.TemplateResponse(request, "admin_learning.html", ctx(
                request, recs=recs, hist=hist, cats=cats, cfg_hist=cfg_hist, page="learning"))

    _fb_hits: dict[str, list[float]] = defaultdict(list)

    @app.post("/api/feedback")
    def feedback(request: Request, trade_id: str = Form(...), understood: str = Form(...),
                 verified: str = Form("no")):
        ip = request.client.host if request.client else "?"
        now = time.time()
        _fb_hits[ip] = [t for t in _fb_hits[ip] if now - t < 3600]
        if len(_fb_hits[ip]) >= 20:
            raise HTTPException(429, "too many feedback submissions")
        _fb_hits[ip].append(now)
        with session_scope() as s:
            if not s.get(Trade, trade_id[:32]):
                raise HTTPException(404, "trade not found")
            s.add(ExplanationFeedback(trade_id=trade_id[:32], role=request.session.get("role") or "public",
                                      understood=understood == "yes", verified_source=verified == "yes"))
        return RedirectResponse(f"/admin/trade/{trade_id[:32]}?thanks=1", 303)

    # ------------------------------------------------------------ optional external tick
    def _cron_authorised(request: Request) -> bool:
        if not settings.cron_secret:
            return False
        bearer = request.headers.get("authorization", "")
        tok = bearer[7:] if bearer.lower().startswith("bearer ") else request.headers.get("x-cron-secret", "")
        return bool(tok) and hmac.compare_digest(tok, settings.cron_secret)

    def _runtime():
        rt = RUNTIME.get("runtime")
        if rt is None:
            from .engine import Engine
            from .jobs import Runtime
            eng = Engine.create(settings)
            rt = Runtime(eng, settings)
            RUNTIME.update(engine=eng, runtime=rt)
        return rt

    @app.api_route("/api/cron/tick", methods=["GET", "POST"])
    def cron_tick(request: Request):
        """Runs every due job. Vercel Cron calls this with 'Authorization: Bearer <CRON_SECRET>'; any external
        scheduler can use the same header or 'x-cron-secret'. Without the secret it is refused."""
        if not _cron_authorised(request):
            auth = request.headers.get("authorization", "")
            why = ("CRON_SECRET not set on server" if not settings.cron_secret else
                   "no Authorization header" if not auth and not request.headers.get("x-cron-secret") else
                   "Authorization header does not start with 'Bearer '" if auth and not auth.lower().startswith("bearer ") else
                   "secret does not match")
            logging.getLogger("anchorline.cron").warning("cron tick refused: %s (ua=%s)", why,
                                                          request.headers.get("user-agent", "")[:60])
            raise HTTPException(403, "forbidden")
        logging.getLogger("anchorline.cron").warning("cron tick accepted (ua=%s)", request.headers.get("user-agent", "")[:60])
        rt = _runtime()
        return {"ran": rt.run_due(settings.tick_budget_seconds), "mode": "serverless" if settings.serverless else "server"}

    return app
