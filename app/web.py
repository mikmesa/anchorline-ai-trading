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
from .db import (AuditLog, ConfigHistory, CredibilityHistory, EmailInstruction, EmailReport, Fill, IncomingEmail,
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


def create_app(start_background: bool = True) -> FastAPI:
    settings = S.get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_db()
        if start_background:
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
        return {"request": request, "role": request.session.get("role"), "user": request.session.get("user"),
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
                "scheduler_running": bool(rt and rt.scheduler and rt.scheduler.running),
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
        return RedirectResponse({"admin": "/admin", "family": "/family", "owner": "/owner"}.get(role, "/login"), 303)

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
    def admin(request: Request, role: str = Depends(require("admin"))):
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
    def admin_trades(request: Request, role: str = Depends(require("admin"))):
        with session_scope() as s:
            trades = s.execute(select(Trade).order_by(Trade.created_at.desc())).scalars().all()
            events = {e.id: e for e in s.execute(select(NewsEvent).where(NewsEvent.id.in_([t.event_id for t in trades if t.event_id]))).scalars()}
            return templates.TemplateResponse(request, "admin_trades.html", ctx(request, trades=trades, events=events,
                                              c=trade_counts(s), page="trades"))

    @app.get("/admin/trade/{trade_id}", response_class=HTMLResponse)
    def admin_trade(request: Request, trade_id: str, role: str = Depends(require("admin"))):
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
            return templates.TemplateResponse(request, "admin_trade.html", ctx(
                request, t=t, ev=ev, prop=prop, orders=orders, fills=fills, cred=cred, related=related, page="trades"))

    @app.get("/admin/events", response_class=HTMLResponse)
    def admin_events(request: Request, status: str | None = None, role: str = Depends(require("admin"))):
        with session_scope() as s:
            q = select(NewsEvent).order_by(NewsEvent.first_seen_at.desc()).limit(300)
            if status:
                q = q.where(NewsEvent.status == status)
            events = s.execute(q).scalars().all()
            return templates.TemplateResponse(request, "admin_events.html", ctx(
                request, events=events, status=status, rejections=rejection_summary(s, utcnow() - timedelta(days=7)),
                page="events"))

    @app.get("/admin/proposals", response_class=HTMLResponse)
    def admin_proposals(request: Request, role: str = Depends(require("admin"))):
        with session_scope() as s:
            props = s.execute(select(TradeProposal).order_by(TradeProposal.created_at.desc()).limit(300)).scalars().all()
            events = {e.id: e for e in s.execute(select(NewsEvent).where(NewsEvent.id.in_([p.event_id for p in props]))).scalars()}
            return templates.TemplateResponse(request, "admin_proposals.html", ctx(request, props=props, events=events,
                                              page="proposals", weights=WEIGHTS, methodology=METHODOLOGY))

    @app.get("/admin/orders", response_class=HTMLResponse)
    def admin_orders(request: Request, role: str = Depends(require("admin"))):
        with session_scope() as s:
            orders = s.execute(select(Order).order_by(Order.created_at.desc()).limit(500)).scalars().all()
            fills = s.execute(select(Fill).order_by(Fill.transaction_time.desc()).limit(500)).scalars().all()
            return templates.TemplateResponse(request, "admin_orders.html", ctx(request, orders=orders, fills=fills,
                                              page="orders"))

    @app.get("/admin/sources", response_class=HTMLResponse)
    def admin_sources(request: Request, role: str = Depends(require("admin"))):
        with session_scope() as s:
            sources = s.execute(select(NewsSource).order_by(NewsSource.current_credibility.desc())).scalars().all()
            hist = s.execute(select(CredibilityHistory).order_by(CredibilityHistory.created_at.desc()).limit(200)).scalars().all()
            polls = s.execute(select(SourcePoll).order_by(SourcePoll.created_at.desc()).limit(60)).scalars().all()
            from .learning import MAX_STEP, NEUTRAL_BAND_PCT, PRIOR_K
            return templates.TemplateResponse(request, "admin_sources.html", ctx(
                request, sources=sources, hist=hist, polls=polls, k=PRIOR_K, step=MAX_STEP, band=NEUTRAL_BAND_PCT,
                page="sources"))

    @app.get("/admin/email", response_class=HTMLResponse)
    def admin_email(request: Request, role: str = Depends(require("admin"))):
        with session_scope() as s:
            inc = s.execute(select(IncomingEmail).order_by(IncomingEmail.created_at.desc()).limit(200)).scalars().all()
            instr = s.execute(select(EmailInstruction).order_by(EmailInstruction.created_at.desc()).limit(200)).scalars().all()
            reports = s.execute(select(EmailReport).order_by(EmailReport.created_at.desc()).limit(50)).scalars().all()
            return templates.TemplateResponse(request, "admin_email.html", ctx(
                request, inc=inc, instr=instr, reports=reports, page="email",
                imap=settings.imap_configured, smtp=settings.smtp_configured,
                authorised=settings.authorised_command_sender, recipient=settings.email_recipient,
                sender=settings.email_sender or "(not configured)"))

    @app.get("/admin/report/{rid}", response_class=HTMLResponse)
    def admin_report(request: Request, rid: str, role: str = Depends(require("admin"))):
        with session_scope() as s:
            r = s.get(EmailReport, rid)
            if not r:
                raise HTTPException(404, "not found")
            return templates.TemplateResponse(request, "admin_report.html", ctx(request, r=r, page="email"))

    @app.get("/admin/config", response_class=HTMLResponse)
    def admin_config(request: Request, role: str = Depends(require("admin"))):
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
    def admin_costs(request: Request, role: str = Depends(require("admin"))):
        with session_scope() as s:
            return templates.TemplateResponse(request, "admin_costs.html", ctx(request, costs=cost_summary(s),
                                              c=trade_counts(s), page="costs"))

    @app.get("/admin/system", response_class=HTMLResponse)
    def admin_system(request: Request, role: str = Depends(require("admin"))):
        with session_scope() as s:
            rt = RUNTIME.get("runtime")
            return templates.TemplateResponse(request, "admin_system.html", ctx(
                request, ls=last_successes(s), jobs=scheduler_status(s), health=recent_health(s, 80),
                next_runs=rt.next_runs() if rt else [], missing=settings.missing_inputs(),
                safety_detail=kv_get(s, "safety_check") or {}, activated=kv_get(s, "activated_at"),
                recon=kv_get(s, "reconciliation_issue"), llm=settings.llm_enabled, llm_model=settings.llm_model,
                page="system"))

    @app.get("/admin/audit", response_class=HTMLResponse)
    def admin_audit(request: Request, role: str = Depends(require("admin"))):
        with session_scope() as s:
            rows = s.execute(select(AuditLog).order_by(AuditLog.created_at.desc()).limit(500)).scalars().all()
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
    def family(request: Request, role: str = Depends(require("family", "admin"))):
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
    def owner(request: Request, role: str = Depends(require("owner", "admin"))):
        with session_scope() as s:
            p = portfolio(s)
            decisions = s.execute(select(Trade).where(Trade.entry_qty > 0).order_by(Trade.created_at.desc()).limit(8)).scalars().all()
            events = {e.id: e for e in s.execute(select(NewsEvent).where(NewsEvent.id.in_([t.event_id for t in decisions if t.event_id]))).scalars()}
            return templates.TemplateResponse(request, "owner.html", ctx(
                request, p=p, c=trade_counts(s), decisions=decisions, events=events, series=equity_series(s),
                rejections=rejection_summary(s, utcnow() - timedelta(hours=24)), ls=last_successes(s)))

    # ------------------------------------------------------------ optional external tick
    @app.post("/api/cron/tick")
    def cron_tick(request: Request):
        tok = request.headers.get("x-cron-secret", "")
        if not settings.cron_secret or not hmac.compare_digest(tok, settings.cron_secret):
            raise HTTPException(403, "forbidden")
        rt = RUNTIME.get("runtime")
        if not rt:
            raise HTTPException(503, "runtime not started")
        from .jobs import run_job
        return {"cycle": str(run_job("trading_cycle", rt.job_trading_cycle))[:500]}

    return app
