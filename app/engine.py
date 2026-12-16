"""Trading engine: news pipeline → scoring → independent risk → Alpaca paper execution → reconciliation → exits.

Alpaca is the source of truth for execution. Nothing is marked filled unless Alpaca reports it.
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any

import httpx
from sqlalchemy import func, or_, select
from sqlalchemy.orm import Session

from . import settings as S
from .broker import Broker, BrokerError, scrub, startup_safety_check
from .classifier import Classification, classify_llm, classify_rules, combine
from .costs import llm_spend_today, record_llm_usage
from .db import (Fill, NewsEvent, NewsSource, Order, PortfolioSnapshot, SourcePoll, Trade, TradeProposal, as_utc,
                 audit, health, kv_get, kv_set, mark_success, parse_ts, session_scope, utcnow)
from .decision import analysis_gate, score_and_gate
from .evidence import (MAX_RESEARCH_ITERATIONS, MAX_SOURCE_QUERIES, RESEARCH_TIME_BUDGET_SECONDS,
                       URL_CHECK_TIMEOUT_SECONDS, EvidenceInput, assess, researchable)
from .learning import apply_learning, retrieve_adjustment
from .safety_state import entry_block_reasons, evaluate_kill_criteria, integrity_ok, orders_allowed, raise_escalation, set_kill
from .market_calendar import NY, TradingCalendar, exit_deadline
from .news_sources import SOURCE_REGISTRY, NewsFetcher, dedupe_key
from .risk import AccountState, MarketState, QuoteState, SystemFlags, evaluate_entry, exit_signal
from .runtime_config import PilotConfig, load_config
from .scoring import corroboration_score, freshness_score, liquidity_score, total_score

log = logging.getLogger("anchorline.engine")

TERMINAL = {"filled", "canceled", "cancelled", "expired", "rejected", "replaced", "not_submitted", "done_for_day"}
OPEN_ORDER_STATES = {"submitting", "unknown", "new", "accepted", "pending_new", "partially_filled", "pending_cancel",
                     "accepted_for_bidding", "held", "calculated", "pending_replace", "stopped", "suspended"}


class Engine:
    def __init__(self, settings: S.Settings, broker: Broker | None = None, fetcher: NewsFetcher | None = None,
                 safety_ok: bool | None = None):
        self.settings = settings
        self.broker = broker
        self.safety_ok = bool(broker) if safety_ok is None else safety_ok
        self.safety_checks: list[dict] = []
        self.account_summary: dict = {}
        self.fetcher = fetcher or NewsFetcher(settings, broker)
        self._cal: TradingCalendar | None = None
        self._cal_at: datetime | None = None
        self._adv_cache: dict[tuple[str, date], float] = {}
        self._sector_cache: dict[str, str | None] = {}
        self._url_cache: dict[str, tuple[int | None, str | None]] = {}
        self.trade_lock = threading.Lock()

    # ------------------------------------------------------------------ setup
    @classmethod
    def create(cls, settings: S.Settings) -> "Engine":
        result, broker = startup_safety_check(settings)
        eng = cls(settings, broker, safety_ok=result.ok)
        eng.safety_checks = result.checks
        eng.account_summary = result.account_summary
        with session_scope() as s:
            eng.ensure_sources(s)
            load_config(s)
            kv_set(s, "safety_check", {"ok": result.ok, "checks": result.checks, "at": utcnow().isoformat()})
            if kv_get(s, "activated_at") is None:
                kv_set(s, "activated_at", utcnow().isoformat())
                audit(s, "system", "activation", {"note": "First activation of the system; no activity before this "
                                                  "timestamp is claimed."})
            health(s, "paper_safety", "ok" if result.ok else "error", result.reason)
            ok_db, why_db = integrity_ok()
            set_kill(s, "database_corruption", not ok_db, f"Integrity check: {why_db}")
            set_kill(s, "wrong_environment", not result.ok, result.reason if not result.ok else "Paper safety check passing")
            audit(s, "system", "startup_safety_check", {"ok": result.ok, "checks": result.checks})
        return eng

    SAFETY_RETRY_SECONDS = 120
    # Failures that only a configuration change (and therefore a redeploy) can fix are not retried.
    NON_RETRYABLE_CHECKS = {"paper_endpoint", "credentials"}

    def recheck_safety(self, broker_factory=None) -> dict:
        """Re-run the full paper-account safety check while trading is disabled, so a transient Alpaca outage at
        boot does not leave trading off until a manual restart. Enabling still requires every check to pass;
        a passing system is never re-checked into a weaker state."""
        if self.broker is not None and self.safety_ok:
            return {"skipped": "safety check already passing"}
        failed = {c["check"] for c in self.safety_checks if not c.get("ok")}
        if failed & self.NON_RETRYABLE_CHECKS:
            return {"skipped": f"configuration problem ({', '.join(sorted(failed))}); fix env vars and redeploy"}
        last = getattr(self, "_last_safety_retry", None)
        if last and (utcnow() - last).total_seconds() < self.SAFETY_RETRY_SECONDS:
            return {"skipped": "retry backoff"}
        self._last_safety_retry = utcnow()
        result, broker = startup_safety_check(self.settings, broker_factory)
        self.safety_checks, self.account_summary = result.checks, result.account_summary
        with session_scope() as s:
            kv_set(s, "safety_check", {"ok": result.ok, "checks": result.checks, "at": utcnow().isoformat()})
            if result.ok and broker is not None:
                self.broker, self.safety_ok = broker, True
                self.fetcher.broker = broker
                health(s, "paper_safety", "ok", "Safety check passed on retry; trading enabled")
                audit(s, "system", "safety_check_recovered", {"checks": result.checks})
            set_kill(s, "wrong_environment", not result.ok,
                     result.reason if not result.ok else "Paper safety check passing (recovered on retry)")
        return {"ok": result.ok, "reason": result.reason}

    def ensure_sources(self, s: Session) -> None:
        for sid, (name, stype, cred) in SOURCE_REGISTRY.items():
            if s.get(NewsSource, sid) is None:
                s.add(NewsSource(id=sid, name=name, source_type=stype, initial_credibility=cred, current_credibility=cred))
        s.flush()

    def calendar(self) -> TradingCalendar | None:
        if self.broker is None:
            return None
        now = utcnow()
        if self._cal is None or self._cal_at is None or now - self._cal_at > timedelta(hours=1):
            self._cal = TradingCalendar.from_broker(self.broker)
            self._cal_at = now
        return self._cal

    def final_pilot_session(self):
        cal = self.calendar()
        if cal is None:
            return None
        return cal.session(S.PILOT_END) or cal.previous_session(S.PILOT_END + timedelta(days=1))

    def pilot_final_cutoff(self, cfg: PilotConfig) -> datetime | None:
        fs = self.final_pilot_session()
        return fs.close_utc - timedelta(minutes=cfg.exit_buffer_minutes) if fs else None

    # ------------------------------------------------------------- ingestion
    def ingest_news(self, feeds: list[str] | None = None) -> dict:
        results = {}
        for name, fn in self.fetcher.feeds().items():
            if feeds and name not in feeds:
                continue
            try:
                items = fn()
                new = self._store_items(items)
                results[name] = {"status": "ok", "items": len(items), "new": new}
                with session_scope() as s:
                    s.add(SourcePoll(feed=name, status="ok", items=len(items), new_items=new))
                    mark_success(s, f"feed:{name}")
                    mark_success(s, "news")
            except Exception as e:  # noqa: BLE001
                msg = scrub(f"{type(e).__name__}: {e}", self.settings)[:500]
                results[name] = {"status": "error", "error": msg}
                with session_scope() as s:
                    s.add(SourcePoll(feed=name, status="error", error=msg))
                    health(s, f"feed:{name}", "degraded", f"Feed {name} failed: {msg}")
        return results

    def _store_items(self, items: list[dict]) -> int:
        new = 0
        now = utcnow()
        with session_scope() as s:
            for it in items:
                if not it.get("headline") or not it.get("published_at"):
                    continue
                if s.execute(select(NewsEvent.id).where(NewsEvent.external_id == it["external_id"][:300])).first():
                    continue
                tickers = it.get("tickers") or []
                ticker = tickers[0] if len(tickers) == 1 else (tickers[0] if tickers and it["feed"] == "sec_8k" else None)
                key = dedupe_key(it["headline"], ticker)
                dup = s.execute(select(NewsEvent.id).where(NewsEvent.dedupe_key == key)
                                .where(NewsEvent.duplicate_of.is_(None)).limit(1)).scalar_one_or_none()
                if dup is None and it.get("url"):
                    dup = s.execute(select(NewsEvent.id).where(NewsEvent.url == it["url"]).limit(1)).scalar_one_or_none()
                src = s.get(NewsSource, it["source_id"]) or s.get(NewsSource, "unverified")
                ev = NewsEvent(
                    external_id=it["external_id"][:300], dedupe_key=key, duplicate_of=dup, feed=it["feed"],
                    source_id=src.id, publisher=it["publisher"], headline=it["headline"][:1000],
                    summary=it.get("summary", ""), url=it.get("url", ""), published_at=it["published_at"],
                    first_seen_at=now, retrieved_at=now, company_name=it.get("company_name"), ticker=ticker,
                    exchange=it.get("exchange"), tickers_mentioned=tickers, source_credibility=src.current_credibility,
                    status="new" if dup is None else "rejected",
                    rejection_reason=None if dup is None else f"Duplicate/syndicated copy of event {dup}",
                    evidence=[], counterarguments=[], score_breakdown={},
                    description=",".join(it.get("sec_items", [])) if it.get("sec_items") else "")
                s.add(ev)
                new += 1
        return new

    # -------------------------------------------------------------- analysis
    def analyse_new_events(self, limit: int = 200) -> int:
        cfg = self._cfg()
        n = 0
        exhibit_budget = 5
        with session_scope() as s:
            events = s.execute(select(NewsEvent).where(NewsEvent.status == "new")
                               .order_by(NewsEvent.published_at.desc()).limit(limit)).scalars().all()
            for ev in events:
                src = s.get(NewsSource, ev.source_id)
                ev.source_credibility = src.current_credibility if src else 0
                stype = src.source_type if src else "unverified"
                age_min = (utcnow() - as_utc(ev.published_at)).total_seconds() / 60
                sec_items = [x for x in (ev.description or "").split(",") if x]
                extra = ""
                if ev.feed == "sec_8k" and exhibit_budget > 0 and any(i in ("2.02", "7.01", "8.01", "1.01") for i in sec_items) \
                        and age_min <= cfg.max_event_age_minutes:
                    extra = self.fetcher.sec_exhibit_text(ev.url)
                    exhibit_budget -= 1
                c = classify_rules(ev.headline, ev.summary, extra, sec_items)
                if self.settings.llm_enabled and ev.ticker and c.sentiment != "neutral" and not c.noise_reason \
                        and age_min <= cfg.max_event_age_minutes and llm_spend_today(s) < self.settings.llm_daily_budget_usd:
                    llm = classify_llm(self.settings.anthropic_api_key, self.settings.llm_model, ev.ticker,
                                       ev.headline, f"{ev.summary} {extra}")
                    c = combine(c, llm)
                    if c.llm_usage:
                        record_llm_usage(s, self.settings, c.llm_usage)
                self._apply_classification(ev, c, extra)
                status, reason = analysis_gate(c, source_type=stype, source_credibility=ev.source_credibility,
                                               ticker=ev.ticker, tickers_mentioned=ev.tickers_mentioned or [],
                                               age_min=age_min, cfg=cfg)
                if stype == "macro":
                    ev.category = "macroeconomic"
                ev.status, ev.rejection_reason = status, reason
                if reason:
                    ev.actionable = False
                if c.noise_reason or not ev.ticker:
                    ev.quality_flags = (["noise"] if c.noise_reason else []) + ([] if ev.ticker else ["missing_ticker"])
                n += 1
        return n

    def _apply_classification(self, ev: NewsEvent, c: Classification, extra: str) -> None:
        ev.category = c.category
        ev.sentiment = c.sentiment
        ev.confidence = round(c.confidence, 1)
        ev.evidence = c.evidence + ([f"Filing exhibit excerpt analysed ({len(extra)} chars)"] if extra else [])
        ev.counterarguments = c.counterarguments
        ev.analysis_method = c.method
        ev.impact = f"materiality {c.materiality:.0f}/100, directional clarity {c.clarity:.0f}/100"
        ev.score_breakdown = {"materiality": c.materiality, "clarity": c.clarity}
        if not ev.description or ev.feed != "sec_8k":
            ev.description = (ev.summary or ev.headline)[:600]

    # -------------------------------------------------------------- market data
    def quote_state(self, symbol: str) -> tuple[QuoteState | None, dict]:
        snap = self.broker.get_snapshot(symbol) if self.broker else None
        if not snap:
            return None, {}
        q = snap.get("latestQuote") or {}
        prev = (snap.get("prevDailyBar") or {}).get("c")
        qt = parse_ts(q.get("t"))
        today = datetime.now(NY).date()
        key = (symbol, today)
        if key not in self._adv_cache:
            bars = self.broker.get_daily_bars(symbol, 20)
            self._adv_cache[key] = (sum(b["c"] * b["v"] for b in bars) / len(bars)) if bars else 0.0
        with session_scope() as s:
            mark_success(s, "market_data")
        return QuoteState(bid=float(q.get("bp") or 0), ask=float(q.get("ap") or 0), quote_time=qt,
                          avg_dollar_volume=self._adv_cache[key], prev_close=float(prev) if prev else None), snap

    def last_price(self, symbol: str) -> float | None:
        snap = self.broker.get_snapshot(symbol) if self.broker else None
        if not snap:
            return None
        t = (snap.get("latestTrade") or {}).get("p")
        q = snap.get("latestQuote") or {}
        if q.get("bp") and q.get("ap"):
            return (float(q["bp"]) + float(q["ap"])) / 2
        return float(t) if t else None

    def sector_for(self, symbol: str) -> str | None:
        if symbol in self._sector_cache:
            return self._sector_cache[symbol]
        sector = None
        try:
            rev = {t: cik for cik, (t, _) in self.fetcher.cik_map().items()}
            cik = rev.get(symbol)
            if cik:
                data = self.fetcher._get(f"https://data.sec.gov/submissions/CIK{cik}.json").json()
                sector = data.get("sicDescription")
        except Exception:  # noqa: BLE001
            sector = None
        self._sector_cache[symbol] = sector
        return sector

    # ------------------------------------------------------------ state views
    def _cfg(self) -> PilotConfig:
        with session_scope() as s:
            return load_config(s)[0]

    def account_state(self) -> AccountState:
        acct = self.broker.get_account()
        positions = self.broker.get_positions()
        orders = self.broker.list_orders("open")
        pending = {}
        for o in orders:
            if o.get("side") == "buy":
                qty = float(o.get("qty") or 0) - float(o.get("filled_qty") or 0)
                px = float(o.get("limit_price") or 0) or float(self.last_price(o["symbol"]) or 0)
                pending[o["symbol"]] = pending.get(o["symbol"], 0) + qty * px
        equity = float(acct["equity"])
        with session_scope() as s:
            peak = max(float(kv_get(s, "peak_equity", 0) or 0), equity)
            kv_set(s, "peak_equity", peak)
            mark_success(s, "alpaca_sync")
        return AccountState(equity=equity, cash=float(acct["cash"]), buying_power=float(acct["buying_power"]),
                            last_equity=float(acct.get("last_equity") or equity), peak_equity=peak,
                            positions={p["symbol"]: float(p["market_value"]) for p in positions if float(p["qty"]) > 0},
                            pending_buys=pending)

    def system_flags(self) -> SystemFlags:
        f = SystemFlags(trading_enabled=self.safety_ok and self.broker is not None)
        try:
            with session_scope() as s:
                issue = kv_get(s, "reconciliation_issue")
                if issue:
                    f.reconciliation_ok = False
                    f.reasons.append(f"Reconciliation: {issue}")
                f.reasons.extend(r for r in entry_block_reasons(s) if "reconciliation_mismatch" not in r)
        except Exception:  # noqa: BLE001
            f.db_ok = False
        today = datetime.now(NY).date()
        if today > S.PILOT_END:
            f.reasons.append("Pilot has ended (after 18 Dec 2026) — no new entries")
        if today < S.PILOT_START:
            f.reasons.append("Pilot has not started")
        return f

    # --------------------------------------------------------- evaluation
    def evaluate_candidates(self) -> list[str]:
        """Score fresh bullish events and pass them through the risk engine; submit approved entries."""
        if self.broker is None:
            return []
        cfg = self._cfg()
        clock = self.broker.get_clock()
        if not clock.get("is_open"):
            return []
        now = utcnow()
        cal = self.calendar()
        sess = cal.session_for(now) if cal else None
        fs = self.final_pilot_session()
        market = MarketState(is_open=True, now=now, session_close=sess.close_utc if sess else None,
                             is_final_pilot_session=bool(fs and sess and sess.day == fs.day))
        flags = self.system_flags()
        submitted = []
        with session_scope() as s:
            ids = s.execute(select(NewsEvent.id).where(NewsEvent.status == "analysed")
                            .order_by(NewsEvent.published_at.desc()).limit(25)).scalars().all()
        # One tick must answer the external scheduler within 30 s; leftovers are evaluated next minute.
        deadline = time.monotonic() + (12 if self.settings.serverless else 150)
        for eid in ids:
            if time.monotonic() > deadline:
                break   # remaining candidates are evaluated on the next cycle (still subject to freshness)
            with self.trade_lock:
                tid = self._evaluate_one(eid, cfg, market, flags)
            if tid:
                submitted.append(tid)
        return submitted

    def _corroboration(self, s: Session, ev: NewsEvent) -> tuple[float, list[str], list[str]]:
        window_start = as_utc(ev.published_at) - timedelta(hours=24)
        others = s.execute(select(NewsEvent).where(NewsEvent.ticker == ev.ticker).where(NewsEvent.id != ev.id)
                           .where(NewsEvent.published_at >= window_start)
                           .where(NewsEvent.published_at <= utcnow())).scalars().all()
        my_type = SOURCE_REGISTRY.get(ev.source_id, ("", "unverified", 0))[1]
        types, primary, srcs = set(), False, []
        for o in others:
            t = SOURCE_REGISTRY.get(o.source_id, ("", "unverified", 0))[1]
            if t == "unverified":
                continue
            if o.sentiment == "bearish" and ev.sentiment == "bullish" and o.category not in ("market_commentary",):
                return -1.0, [f"Contradictory {o.publisher} item: {o.headline[:120]}"], []
            if o.source_id == ev.source_id or o.duplicate_of:
                continue   # same publisher or syndication is not independent corroboration
            if t != my_type:
                types.add(t)
                srcs.append(o.source_id)
                if t in ("regulatory", "official"):
                    primary = True
        if my_type in ("regulatory", "official"):
            primary = True
        return corroboration_score(primary, len(types)), [], list(dict.fromkeys(srcs))

    def _check_url(self, url: str | None) -> tuple[int | None, str | None]:
        if not url:
            return None, "no url"
        if url in self._url_cache:
            return self._url_cache[url]
        try:
            r = httpx.head(url, timeout=URL_CHECK_TIMEOUT_SECONDS, follow_redirects=True,
                           headers={"User-Agent": self.settings.sec_user_agent})
            if r.status_code in (405, 400):
                with httpx.stream("GET", url, timeout=URL_CHECK_TIMEOUT_SECONDS, follow_redirects=True,
                                  headers={"User-Agent": self.settings.sec_user_agent}) as g:
                    res = (g.status_code, None)
            else:
                res = (r.status_code, None)
        except httpx.HTTPError as e:
            res = (None, type(e).__name__)
        self._url_cache[url] = res
        return res

    def _evidence_context(self, s: Session, ev: NewsEvent) -> dict:
        corr, contradictions, corr_sources = self._corroboration(s, ev)
        src = s.get(NewsSource, ev.source_id)
        return {"corr": corr, "contradictions": contradictions, "corr_sources": corr_sources,
                "source_type": src.source_type if src else "unverified",
                "primary": corr >= 100}

    def _evaluate_one(self, eid: str, cfg: PilotConfig, market: MarketState, flags: SystemFlags) -> str | None:
        started = time.monotonic()
        with session_scope() as s:
            ev = s.get(NewsEvent, eid)
            if ev is None or ev.status != "analysed":
                return None
            age_min = (utcnow() - as_utc(ev.published_at)).total_seconds() / 60
            if age_min > cfg.max_event_age_minutes:
                ev.status, ev.rejection_reason = "rejected", f"Became stale before evaluation ({age_min:.0f} min)"
                return None
            symbol = ev.ticker.upper()
            snap_ev = {k: getattr(ev, k) for k in ("headline", "publisher", "url", "published_at", "tickers_mentioned",
                                                   "summary", "company_name", "source_credibility", "duplicate_of",
                                                   "sentiment", "counterarguments", "category", "source_id")}
            ctx = self._evidence_context(s, ev)
        # ---- Research loop (network phase; no DB session held open) -------------------------------
        queries: list[str] = []
        try:
            asset = self.broker.get_asset(symbol)
            quote, snap = self.quote_state(symbol)
            acct = self.account_state()
            sector = self.sector_for(symbol) if cfg.allowed_sectors else None
            bench = self.last_price("SPY")
        except BrokerError as e:
            with session_scope() as s:
                ev = s.get(NewsEvent, eid)
                ev.status, ev.rejection_reason = "rejected", scrub(f"Market/account data unavailable: {e}", self.settings)[:300]
                health(s, "market_data", "degraded", ev.rejection_reason)
            return None
        queries.append(f"alpaca:asset+snapshot:{symbol}")
        url_status, url_err = self._check_url(snap_ev["url"])
        queries.append("link_check")
        company_name = snap_ev["company_name"]
        iteration = 1
        while True:
            report = assess(EvidenceInput(
                headline=snap_ev["headline"], publisher=snap_ev["publisher"], url=snap_ev["url"],
                published_at=as_utc(snap_ev["published_at"]), now=utcnow(), ticker=symbol,
                tickers_mentioned=snap_ev["tickers_mentioned"] or [symbol], text=snap_ev["summary"] or "",
                company_name=company_name, asset=asset, source_type=ctx["source_type"],
                source_credibility=snap_ev["source_credibility"], min_source_credibility=cfg.min_source_credibility,
                max_event_age_minutes=cfg.max_event_age_minutes, duplicate_of=snap_ev["duplicate_of"],
                sentiment=snap_ev["sentiment"], counterarguments=snap_ev["counterarguments"] or [],
                contradicting_items=ctx["contradictions"], url_http_status=url_status, url_error=url_err,
                has_quote=bool(quote and quote.bid > 0 and quote.ask > 0),
                has_liquidity=bool(quote and quote.avg_dollar_volume > 0), primary_confirmed=ctx["primary"],
                iterations=iteration, queries=queries))
            gaps = researchable(report.missing)
            if (report.sufficient or not gaps or iteration >= MAX_RESEARCH_ITERATIONS
                    or len(queries) >= MAX_SOURCE_QUERIES + 2
                    or time.monotonic() - started > RESEARCH_TIME_BUDGET_SECONDS):
                break
            iteration += 1
            # Seek additional information for the specific gaps; never fill gaps with assumptions.
            if "identity_confirmed" in gaps:
                try:
                    rev = {t: name for t, name in self.fetcher.cik_map().values()}
                    if symbol in rev:
                        company_name = rev[symbol]
                    queries.append("sec:company_tickers")
                except Exception:  # noqa: BLE001
                    queries.append("sec:company_tickers(failed)")
                try:
                    more = self.broker.get_news(after=utcnow() - timedelta(hours=24), limit=20, symbols=[symbol])
                    queries.append(f"alpaca:news:{symbol}")
                    self._store_items(self.fetcher.alpaca_items(more))
                    with session_scope() as s:
                        ctx = self._evidence_context(s, s.get(NewsEvent, eid))
                except Exception:  # noqa: BLE001
                    queries.append(f"alpaca:news:{symbol}(failed)")
            if "url_reachable" in gaps and url_err:
                self._url_cache.pop(snap_ev["url"], None)
                url_status, url_err = self._check_url(snap_ev["url"])
                queries.append("link_recheck")
            if "market_data" in gaps:
                try:
                    self._adv_cache.pop((symbol, datetime.now(NY).date()), None)
                    quote, snap = self.quote_state(symbol)
                    queries.append(f"alpaca:snapshot_retry:{symbol}")
                except BrokerError:
                    queries.append(f"alpaca:snapshot_retry:{symbol}(failed)")

        with session_scope() as s:
            ev = s.get(NewsEvent, eid)
            if ev is None or ev.status != "analysed":
                return None
            if asset and not ev.company_name:
                ev.company_name = company_name or asset.get("name")
            if asset:
                ev.exchange = asset.get("exchange")
            ev.evidence_report = report.as_dict()
            ev.quality_flags = report.quality_flags
            mat = float(ev.score_breakdown.get("materiality", 0))
            clar = float(ev.score_breakdown.get("clarity", 0))
            adj, adj_note = retrieve_adjustment(s, ev.category, ev.source_id)
            g = score_and_gate(source_credibility=ev.source_credibility, materiality=mat, clarity=clar,
                               confidence=ev.confidence, counterarguments=ev.counterarguments or [], age_min=age_min,
                               quote=quote, corroboration=ctx["corr"], contradictions=ctx["contradictions"], cfg=cfg,
                               learning_adjustment=adj, learning_note=adj_note)
            ev.score, ev.score_breakdown, ev.priced_in = g.total, g.breakdown, g.priced_in
            if ctx["contradictions"]:
                ev.counterarguments = (ev.counterarguments or []) + ctx["contradictions"]
            reasons = list(g.reasons)
            if not report.sufficient:
                reasons.insert(0, "Insufficient evidence after research — missing: " + ", ".join(report.missing))
                if g.eligible:
                    raise_escalation(s, "insufficient_evidence", "medium",
                                     f"{symbol}: otherwise-qualifying event (score {g.total:.1f}) rejected; missing "
                                     + ", ".join(report.missing), "news_event", ev.id)
            open_syms = set(s.execute(select(Trade.symbol).where(Trade.status.in_(["pending_entry", "open", "exit_pending"]))).scalars())
            decision = evaluate_entry(symbol=symbol, cfg=cfg, acct=acct, market=market, quote=quote, asset=asset,
                                      flags=flags, open_trade_symbols=open_syms, open_position_count=len(open_syms),
                                      sector=sector)
            reasoning = (f"{ev.publisher} reported: \"{ev.headline}\" (published {as_utc(ev.published_at):%Y-%m-%d %H:%M} UTC, "
                         f"before this decision). Classified as {ev.category.replace('_', ' ')} / {ev.sentiment} with "
                         f"confidence {ev.confidence:.0f}. Evidence: {'; '.join(ev.evidence[:3])}. Evidence sufficiency: "
                         f"{'all required checks passed' if report.sufficient else 'INSUFFICIENT'} after {report.iterations} "
                         f"research iteration(s). Score {g.total:.1f}/100 (threshold {cfg.min_trade_score}). Source "
                         f"credibility {ev.source_credibility:.0f}. Price context: {g.priced_in}."
                         + (f" Learning applied: {adj_note}." if adj_note else ""))
            all_reasons = reasons + decision.rejections
            approved = not all_reasons
            prop = TradeProposal(event_id=ev.id, symbol=symbol, score=g.total, qty=decision.qty, limit_price=decision.limit_price,
                                 notional=decision.notional, decision="approved" if approved else "rejected",
                                 risk_checks=decision.checks, rejection_reasons=all_reasons, reasoning=reasoning,
                                 config_snapshot=cfg.model_dump())
            s.add(prop)
            s.flush()
            ev.actionable = approved
            if not approved:
                ev.status, ev.rejection_reason = "rejected", "; ".join(all_reasons)[:2000]
                audit(s, "risk_engine", "proposal_rejected", {"symbol": symbol, "reasons": all_reasons}, "rejected",
                      "proposal", prop.id)
                return None
            trade = Trade(symbol=symbol, event_id=ev.id, proposal_id=prop.id, status="pending_entry",
                          source_ids=list(dict.fromkeys([ev.source_id] + ctx["corr_sources"])),
                          source_credibility_at_entry=ev.source_credibility, event_category=ev.category,
                          confidence_at_entry=ev.confidence, score_at_entry=g.total, reasoning=reasoning,
                          requested_qty=decision.qty, benchmark_entry=bench,
                          exit_policy={"stop_loss_pct": cfg.stop_loss_pct, "take_profit_pct": cfg.take_profit_pct,
                                       "max_holding_sessions": cfg.max_holding_sessions,
                                       "exit_buffer_minutes": cfg.exit_buffer_minutes,
                                       "adverse_news_exit": True, "pilot_end_liquidation": True})
            s.add(trade)
            s.flush()
            prop.trade_id = trade.id
            ev.trade_id, ev.status = trade.id, "traded"
            audit(s, "engine", "proposal_approved", {"symbol": symbol, "qty": decision.qty, "limit": decision.limit_price,
                                                     "score": g.total}, "ok", "trade", trade.id)
            tid = trade.id
        self.submit_order(tid, purpose="entry", side="buy", qty=decision.qty, order_type="limit",
                          limit_price=decision.limit_price)
        return tid

    # -------------------------------------------------------------- execution
    def submit_order(self, trade_id: str, *, purpose: str, side: str, qty: float, order_type: str,
                     limit_price: float | None = None) -> Order | None:
        """Idempotent submission: the Order row (with deterministic client_order_id) is committed BEFORE the
        API call, so a crash/timeout can always be resolved by querying Alpaca for that client_order_id."""
        with session_scope() as s:
            n = s.execute(select(func.count()).select_from(Order).where(Order.trade_id == trade_id)
                          .where(Order.purpose == purpose)).scalar_one()
            coid = f"al-{trade_id}-{purpose[:2]}{n + 1}"
            order = Order(client_order_id=coid, trade_id=trade_id, purpose=purpose, symbol=s.get(Trade, trade_id).symbol,
                          side=side, order_type=order_type, qty=qty, limit_price=limit_price, status="submitting")
            s.add(order)
        payload = dict(symbol=order.symbol, qty=int(qty) if float(qty).is_integer() else qty, side=side, type=order_type,
                       time_in_force="day", client_order_id=coid)
        if order_type == "limit":
            payload["limit_price"] = f"{limit_price:.2f}"
        try:
            resp = self.broker.submit_order(**payload)
            self._update_order_from(order.id, resp)
            with session_scope() as s:
                audit(s, "engine", f"order_submitted_{purpose}", {"client_order_id": coid, "symbol": order.symbol,
                                                                  "qty": qty, "type": order_type, "limit": limit_price},
                      "ok", "order", order.id)
        except BrokerError as e:
            if e.status is None:   # timeout / network → never resubmit blindly; look it up
                existing = self._lookup_client_order(coid)
                if existing:
                    self._update_order_from(order.id, existing)
                else:
                    self._set_order(order.id, status="unknown", error=str(e)[:500])
            else:
                self._set_order(order.id, status="rejected", error=str(e)[:500])
                with session_scope() as s:
                    audit(s, "engine", f"order_rejected_{purpose}", {"client_order_id": coid, "error": str(e)[:300]},
                          "rejected", "order", order.id)
                    health(s, "execution", "degraded", f"Order {coid} rejected: {str(e)[:200]}")
        self.reconcile_trade(trade_id)
        return order

    def _lookup_client_order(self, coid: str) -> dict | None:
        try:
            return self.broker.get_order_by_client_id(coid)
        except BrokerError:
            return None

    def _set_order(self, order_id: str, **fields: Any) -> None:
        with session_scope() as s:
            o = s.get(Order, order_id)
            for k, v in fields.items():
                setattr(o, k, v)

    def _update_order_from(self, order_id: str, data: dict) -> None:
        _dt = parse_ts
        with session_scope() as s:
            o = s.get(Order, order_id)
            o.alpaca_order_id = data.get("id") or o.alpaca_order_id
            o.status = data.get("status", o.status)
            o.filled_qty = float(data.get("filled_qty") or 0)
            o.filled_avg_price = float(data["filled_avg_price"]) if data.get("filled_avg_price") else None
            o.submitted_at = _dt(data.get("submitted_at")) or o.submitted_at
            o.filled_at = _dt(data.get("filled_at")) or o.filled_at
            o.raw = {k: data.get(k) for k in ("id", "client_order_id", "status", "symbol", "qty", "filled_qty",
                                              "filled_avg_price", "type", "limit_price", "side", "submitted_at",
                                              "filled_at", "canceled_at", "expired_at", "failed_at")}

    def reconcile_orders(self) -> int:
        """Refresh every non-terminal order from Alpaca; cancel stale entry orders."""
        cfg = self._cfg()
        with session_scope() as s:
            rows = s.execute(select(Order).where(Order.status.in_(OPEN_ORDER_STATES))).scalars().all()
            pending = [(o.id, o.alpaca_order_id, o.client_order_id, o.purpose, as_utc(o.created_at), o.trade_id, o.status)
                       for o in rows]
        touched = set()
        for oid, aid, coid, purpose, created, tid, status in pending:
            data = None
            try:
                data = self.broker.get_order(aid) if aid else self.broker.get_order_by_client_id(coid)
            except BrokerError as e:
                with session_scope() as s:
                    health(s, "reconciliation", "degraded", f"Order lookup failed for {coid}: {str(e)[:200]}")
                continue
            if data is None:
                if status in ("submitting", "unknown") and utcnow() - created > timedelta(minutes=3):
                    self._set_order(oid, status="not_submitted", error="Alpaca has no order with this client_order_id")
                    touched.add(tid)
                continue
            self._update_order_from(oid, data)
            touched.add(tid)
            st = data.get("status")
            age = utcnow() - created
            timeout = cfg.entry_order_timeout_minutes if purpose == "entry" else 2
            if st not in TERMINAL and age > timedelta(minutes=timeout) and st != "pending_cancel":
                try:
                    self.broker.cancel_order(data["id"])
                    with session_scope() as s:
                        audit(s, "engine", f"order_cancel_timeout_{purpose}", {"client_order_id": coid}, "ok", "order", oid)
                    refreshed = self.broker.get_order(data["id"])
                    if refreshed:
                        self._update_order_from(oid, refreshed)
                except BrokerError:
                    pass
        for tid in touched:
            self.reconcile_trade(tid)
        with session_scope() as s:
            mark_success(s, "alpaca_sync")
        return len(pending)

    def reconcile_trade(self, trade_id: str) -> None:
        with session_scope() as s:
            t = s.get(Trade, trade_id)
            if t is None:
                return
            orders = s.execute(select(Order).where(Order.trade_id == trade_id)).scalars().all()
            entries = [o for o in orders if o.purpose == "entry"]
            exits = [o for o in orders if o.purpose == "exit"]
            eq = sum(o.filled_qty for o in entries)
            if eq > 0:
                t.entry_qty = eq
                t.entry_avg_price = sum(o.filled_qty * (o.filled_avg_price or 0) for o in entries) / eq
                filled_times = [as_utc(o.filled_at) for o in entries if o.filled_at]
                t.entry_filled_at = t.entry_filled_at or (min(filled_times) if filled_times else utcnow())
            entries_open = any(o.status not in TERMINAL for o in entries)
            if t.status == "pending_entry" and not entries_open:
                if eq > 0:
                    t.status = "open"
                    self._set_deadline(t)
                    audit(s, "engine", "position_opened", {"symbol": t.symbol, "qty": eq, "avg": t.entry_avg_price},
                          "ok", "trade", t.id)
                else:
                    t.status = "cancelled"
                    t.exit_reason = "entry_not_filled"
                    audit(s, "engine", "entry_unfilled", {"symbol": t.symbol}, "ok", "trade", t.id)
            elif t.status == "pending_entry" and eq > 0 and t.exit_deadline is None:
                self._set_deadline(t)
            xq = sum(o.filled_qty for o in exits)
            if xq > 0:
                t.exit_qty = xq
                t.exit_avg_price = sum(o.filled_qty * (o.filled_avg_price or 0) for o in exits) / xq
            exits_open = any(o.status not in TERMINAL for o in exits)
            if t.status in ("exit_pending", "open") and t.entry_qty > 0 and xq >= t.entry_qty - 1e-9 and not exits_open:
                t.status = "closed"
                ft = [as_utc(o.filled_at) for o in exits if o.filled_at]
                t.exit_filled_at = max(ft) if ft else utcnow()
                t.realized_pnl = round((t.exit_avg_price - t.entry_avg_price) * t.entry_qty, 2)
                t.return_pct = round((t.exit_avg_price / t.entry_avg_price - 1) * 100, 3)
                if t.benchmark_entry and t.benchmark_exit:
                    t.excess_return_pct = round(t.return_pct - (t.benchmark_exit / t.benchmark_entry - 1) * 100, 3)
                ups = apply_learning(s, t)
                audit(s, "engine", "round_trip_completed", {"symbol": t.symbol, "pnl": t.realized_pnl,
                                                            "return_pct": t.return_pct, "learning": ups}, "ok", "trade", t.id)
            elif t.status == "exit_pending" and not exits_open and xq < t.entry_qty:
                t.status = "open"   # exit order ended unfilled/partial → manage_exits will resubmit (market)

    def _set_deadline(self, t: Trade) -> None:
        cal = self.calendar()
        if cal is None:
            return
        entry_day = as_utc(t.entry_filled_at).astimezone(NY).date()
        max_sessions = int(t.exit_policy.get("max_holding_sessions", S.HARD_MAX_HOLDING_SESSIONS))
        max_sessions = min(max_sessions, S.HARD_MAX_HOLDING_SESSIONS)
        sess, deadline = exit_deadline(cal, entry_day, max_sessions, int(t.exit_policy.get("exit_buffer_minutes", 15)),
                                       S.PILOT_END)
        t.entry_session = entry_day.isoformat()
        t.latest_exit_session = sess.day.isoformat()
        t.exit_deadline = deadline

    def manage_exits(self) -> list[str]:
        """Stop-loss, take-profit, adverse news, max holding period and pilot-end liquidation."""
        if self.broker is None:
            return []
        cfg = self._cfg()
        clock = self.broker.get_clock()
        now = utcnow()
        cutoff = self.pilot_final_cutoff(cfg)
        actions = []
        with session_scope() as s:
            opens = s.execute(select(Trade).where(Trade.status == "open")).scalars().all()
            items = [(t.id, t.symbol, t.entry_avg_price, as_utc(t.exit_deadline), as_utc(t.entry_filled_at),
                      t.entry_qty - t.exit_qty, t.exit_reason) for t in opens]
        for tid, sym, entry_px, deadline, filled_at, remaining, prior_reason in items:
            if remaining <= 0:
                continue
            with session_scope() as s:
                bearish = s.execute(select(NewsEvent.id).where(NewsEvent.ticker == sym)
                                    .where(NewsEvent.status == "bearish_signal")
                                    .where(NewsEvent.source_credibility >= cfg.min_source_credibility)
                                    .where(NewsEvent.published_at > (filled_at or now))).first() is not None
            try:
                px = self.last_price(sym)
            except BrokerError:
                px = None
            reason = exit_signal(entry_price=entry_px or 0, last_price=px or 0, now=now, deadline=deadline, cfg=cfg,
                                 pilot_final_cutoff=cutoff, bearish_event=bearish)
            if prior_reason and not reason:
                reason = prior_reason   # a previous exit attempt did not complete — keep exiting
            if not reason:
                continue
            if not clock.get("is_open"):
                with session_scope() as s:
                    health(s, "exits", "info", f"{sym}: exit due ({reason}) but market closed; will exit at next open")
                continue
            with self.trade_lock:
                with session_scope() as s:
                    t = s.get(Trade, tid)
                    if t.status != "open":
                        continue
                    t.status, t.exit_reason = "exit_pending", reason
                    t.benchmark_exit = self.last_price("SPY")
                    n_exits = s.execute(select(func.count()).select_from(Order).where(Order.trade_id == tid)
                                        .where(Order.purpose == "exit")).scalar_one()
                urgent = reason in ("max_holding_period", "pilot_end") or n_exits > 0
                bid = None
                if not urgent:
                    snap = self.broker.get_snapshot(sym) or {}
                    bid = float((snap.get("latestQuote") or {}).get("bp") or 0) or None
                if urgent or not bid:
                    self.submit_order(tid, purpose="exit", side="sell", qty=remaining, order_type="market")
                else:
                    self.submit_order(tid, purpose="exit", side="sell", qty=remaining, order_type="limit",
                                      limit_price=round(bid * 0.995, 2))
            actions.append(f"{sym}:{reason}")
        return actions

    def reconcile_positions(self) -> dict:
        """Compare Alpaca positions with internal open trades; flag discrepancies; adopt external positions."""
        positions = {p["symbol"]: p for p in self.broker.get_positions()}
        issues = []
        with session_scope() as s:
            open_trades = s.execute(select(Trade).where(Trade.status.in_(["open", "exit_pending", "pending_entry"]))).scalars().all()
            internal: dict[str, float] = {}
            for t in open_trades:
                internal[t.symbol] = internal.get(t.symbol, 0) + (t.entry_qty - t.exit_qty)
            for sym, p in positions.items():
                qty = float(p["qty"])
                if sym not in internal:
                    if qty < 0:
                        issues.append(f"Unexpected short position {sym} {qty}")
                        continue
                    t = Trade(symbol=sym, status="open", is_external=True, entry_qty=qty,
                              entry_avg_price=float(p["avg_entry_price"]), entry_filled_at=utcnow(),
                              reasoning="Position found at Alpaca that was not opened by this system. Adopted for "
                                        "monitoring and pilot-end liquidation; excluded from the completed-trade count.",
                              exit_policy={"max_holding_sessions": S.HARD_MAX_HOLDING_SESSIONS, "exit_buffer_minutes": 15})
                    s.add(t)
                    s.flush()
                    self._set_deadline(t)
                    audit(s, "reconciliation", "external_position_adopted", {"symbol": sym, "qty": qty}, "warning", "trade", t.id)
                elif abs(internal[sym] - qty) > 1e-6:
                    # tolerate in-flight fills: only flag if no orders are open for this symbol
                    inflight = s.execute(select(Order.id).where(Order.symbol == sym)
                                         .where(Order.status.in_(OPEN_ORDER_STATES))).first()
                    if not inflight:
                        issues.append(f"{sym}: Alpaca qty {qty} vs internal {internal[sym]}")
            for sym, q in internal.items():
                if q > 1e-6 and sym not in positions:
                    inflight = s.execute(select(Order.id).where(Order.symbol == sym)
                                         .where(Order.status.in_(OPEN_ORDER_STATES))).first()
                    if not inflight:
                        issues.append(f"{sym}: internal qty {q} but no Alpaca position")
            prev = kv_get(s, "reconciliation_issue")
            kv_set(s, "reconciliation_issue", "; ".join(issues) if issues else None)
            if issues:
                health(s, "reconciliation", "error", "; ".join(issues))
            elif prev:
                health(s, "reconciliation", "ok", "Reconciliation discrepancy cleared")
        return {"issues": issues, "positions": len(positions)}

    def sync_fills(self) -> int:
        n = 0
        acts = self.broker.get_fill_activities()
        with session_scope() as s:
            for a in acts:
                aid = a.get("id")
                if not aid or s.get(Fill, aid):
                    continue
                o = s.execute(select(Order).where(Order.alpaca_order_id == a.get("order_id"))).scalar_one_or_none()
                s.add(Fill(id=aid, alpaca_order_id=a.get("order_id", ""), order_id=o.id if o else None,
                           trade_id=o.trade_id if o else None, symbol=a.get("symbol", ""), side=a.get("side", ""),
                           qty=float(a.get("qty") or 0), price=float(a.get("price") or 0),
                           transaction_time=parse_ts(a.get("transaction_time")) or utcnow()))
                n += 1
        return n

    def snapshot(self) -> dict | None:
        if self.broker is None:
            return None
        acct = self.broker.get_account()
        pos = self.broker.get_positions()
        with session_scope() as s:
            s.add(PortfolioSnapshot(equity=float(acct["equity"]), cash=float(acct["cash"]),
                                    long_market_value=float(acct.get("long_market_value") or 0),
                                    buying_power=float(acct["buying_power"]), last_equity=float(acct.get("last_equity") or 0),
                                    positions=[{k: p.get(k) for k in ("symbol", "qty", "avg_entry_price", "market_value",
                                                                       "current_price", "unrealized_pl", "unrealized_plpc")}
                                               for p in pos]))
            kv_set(s, "latest_account", {k: acct.get(k) for k in ("equity", "cash", "buying_power", "last_equity",
                                                                    "long_market_value", "status")})
            kv_set(s, "latest_positions", [{k: p.get(k) for k in ("symbol", "qty", "avg_entry_price", "market_value",
                                                                   "current_price", "unrealized_pl", "unrealized_plpc",
                                                                   "lastday_price")} for p in pos])
            mark_success(s, "alpaca_sync")
            try:
                from .assessment import capture_baseline
                n_open = len(self.broker.list_orders("open")) if not kv_get(s, "baseline") else 0
                capture_baseline(s, acct, pos, n_open)
            except BrokerError:
                pass
        return acct

    # ---------------------------------------------------------------- cycle
    def trading_cycle(self) -> dict:
        """One autonomous cycle. Exits and reconciliation run even when entries are blocked."""
        out: dict[str, Any] = {}
        if self.broker is None:
            return {"skipped": "trading disabled: paper safety check failed or credentials missing"}
        out["orders"] = self.reconcile_orders()
        out["fills"] = self.sync_fills()
        out["positions"] = self.reconcile_positions()
        try:
            acct = self.broker.get_account()
            pos = self.broker.get_positions()
            is_open = bool(self.broker.get_clock().get("is_open"))
        except BrokerError as e:
            acct, pos, is_open = None, [], False
            with session_scope() as s:
                health(s, "alpaca", "error", scrub(f"Account/positions unavailable: {e}", self.settings))
        out["kill_state"] = evaluate_kill_criteria(self, acct, pos, is_open)
        with session_scope() as s:
            allowed = orders_allowed(s)
        if not allowed:
            out["halted"] = "shutdown-level kill criterion active: no orders placed"
            return out
        out["exits"] = self.manage_exits()      # risk-reducing exits continue under pause_entries
        out["entries"] = self.evaluate_candidates()
        with session_scope() as s:
            mark_success(s, "trading_cycle")
        return out
