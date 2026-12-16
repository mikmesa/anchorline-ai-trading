"""Test fixtures. MockBroker exists ONLY for automated tests and is never importable by the app."""
from __future__ import annotations

import itertools
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import db as dbm  # noqa: E402
from app import settings as S  # noqa: E402
from app.broker import BrokerError  # noqa: E402


class MockBroker:
    """In-memory stand-in for Alpaca used only by unit tests (clearly not real execution)."""
    is_mock = True

    def __init__(self, now: datetime | None = None):
        self.now = now or datetime(2026, 12, 16, 16, 0, tzinfo=timezone.utc)   # 11:00 ET
        self.account = {"account_number": "PA1234567", "status": "ACTIVE", "equity": "100000", "cash": "100000",
                        "buying_power": "200000", "last_equity": "100000", "currency": "USD", "long_market_value": "0",
                        "trading_blocked": False, "account_blocked": False}
        self.orders: dict[str, dict] = {}
        self.positions: dict[str, dict] = {}
        self.submitted: list[dict] = []
        self.fail_next_submit: str | None = None   # "timeout_after_accept" | "timeout_before" | "reject"
        self.prices = {"AAPL": 200.0, "SPY": 600.0, "XYZ": 50.0}
        self.is_open = True
        self._ids = itertools.count(1)
        self.auto_fill = True

    # account / clock / calendar
    def get_account(self):
        return dict(self.account)

    def get_clock(self):
        return {"is_open": self.is_open, "timestamp": self.now.isoformat()}

    def get_calendar(self, start, end):
        out, d = [], start
        while d <= end:
            if d.weekday() < 5 and d != date(2026, 12, 25):
                out.append({"date": d.isoformat(), "open": "09:30", "close": "16:00"})
            d += timedelta(days=1)
        return out

    def get_positions(self):
        return [dict(p) for p in self.positions.values() if float(p["qty"]) != 0]

    def list_orders(self, status="open", limit=500, after=None):
        return [o for o in self.orders.values() if o["status"] in ("new", "accepted", "partially_filled")]

    def get_order(self, oid):
        return self.orders.get(oid)

    def get_order_by_client_id(self, coid):
        return next((o for o in self.orders.values() if o["client_order_id"] == coid), None)

    def _fill(self, o, qty=None):
        qty = float(o["qty"]) if qty is None else qty
        px = self.prices[o["symbol"]]
        o["filled_qty"] = str(qty)
        o["filled_avg_price"] = str(px)
        o["status"] = "filled" if qty >= float(o["qty"]) else "partially_filled"
        o["filled_at"] = self.now.isoformat()
        p = self.positions.setdefault(o["symbol"], {"symbol": o["symbol"], "qty": "0", "avg_entry_price": "0",
                                                    "market_value": "0", "unrealized_pl": "0", "current_price": str(px)})
        q = float(p["qty"]) + (qty if o["side"] == "buy" else -qty)
        if o["side"] == "buy":
            p["avg_entry_price"] = str(px)
        p["qty"] = str(q)
        p["market_value"] = str(q * px)
        if q == 0:
            self.positions.pop(o["symbol"])

    def submit_order(self, **kw):
        mode, self.fail_next_submit = self.fail_next_submit, None
        if mode == "reject":
            raise BrokerError("POST /v2/orders -> HTTP 422: insufficient buying power", 422)
        if mode == "timeout_before":
            raise BrokerError("timeout calling POST /v2/orders", None)
        if any(o["client_order_id"] == kw["client_order_id"] for o in self.orders.values()):
            raise BrokerError("client_order_id must be unique", 422)
        oid = f"ord-{next(self._ids)}"
        o = {"id": oid, "client_order_id": kw["client_order_id"], "symbol": kw["symbol"], "qty": str(kw["qty"]),
             "side": kw["side"], "type": kw["type"], "limit_price": kw.get("limit_price"), "status": "accepted",
             "filled_qty": "0", "filled_avg_price": None, "submitted_at": self.now.isoformat()}
        self.orders[oid] = o
        self.submitted.append(o)
        if self.auto_fill:
            self._fill(o)
        if mode == "timeout_after_accept":
            raise BrokerError("timeout calling POST /v2/orders", None)
        return dict(o)

    def cancel_order(self, oid):
        o = self.orders[oid]
        if o["status"] not in ("filled",):
            o["status"] = "canceled"

    def get_asset(self, symbol):
        names = {"AAPL": "Apple Inc. Common Stock", "XYZ": "Xyzzy Robotics Inc. Common Stock"}
        return {"symbol": symbol, "name": names.get(symbol, f"{symbol} Inc. Common Stock"), "class": "us_equity", "exchange": "NASDAQ",
                "status": "active", "tradable": True}

    def get_fill_activities(self, after=None):
        return [{"id": f"act-{o['id']}", "order_id": o["id"], "symbol": o["symbol"], "side": o["side"],
                 "qty": o["filled_qty"], "price": o["filled_avg_price"], "transaction_time": o.get("filled_at")}
                for o in self.orders.values() if float(o["filled_qty"]) > 0]

    def get_portfolio_history(self, period="1W", timeframe="15Min"):
        return {}

    def get_snapshot(self, symbol):
        px = self.prices.get(symbol, 50.0)
        return {"latestQuote": {"bp": px - 0.02, "ap": px + 0.02, "t": self.now.isoformat()},
                "latestTrade": {"p": px}, "prevDailyBar": {"c": px}}

    def get_daily_bars(self, symbol, days=30):
        return [{"c": self.prices.get(symbol, 50.0), "v": 5_000_000}] * 20

    def get_news(self, after=None, limit=50, symbols=None):
        return []


@pytest.fixture()
def fresh_db(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path}/test.db"
    monkeypatch.setenv("DATABASE_URL", url)
    S.reset_settings()
    dbm.init_db(url)
    yield url
    S.reset_settings()


@pytest.fixture()
def broker():
    return MockBroker()


@pytest.fixture()
def engine(fresh_db, broker, monkeypatch):
    from app.engine import Engine
    from app.news_sources import NewsFetcher

    class NoFeeds(NewsFetcher):
        def feeds(self):
            return {}

        def cik_map(self):
            return {}

        def sec_exhibit_text(self, url, max_chars=6000):
            return ""

    st = S.get_settings()
    eng = Engine(st, broker, fetcher=NoFeeds(st, broker), safety_ok=True)
    eng._check_url = lambda url: (200, None) if url else (None, "no url")   # no network in unit tests
    monkeypatch.setattr("app.engine.utcnow", lambda: broker.now)
    with dbm.session_scope() as s:
        eng.ensure_sources(s)
    return eng


def add_event(headline, ticker="AAPL", source_id="benzinga", minutes_ago=5, now=None, status="new", **kw):
    now = now or datetime(2026, 12, 16, 16, 0, tzinfo=timezone.utc)
    with dbm.session_scope() as s:
        ev = dbm.NewsEvent(external_id=kw.pop("external_id", f"t:{headline}:{ticker}:{minutes_ago}"),
                           dedupe_key=headline[:50] + str(ticker), feed="test", source_id=source_id, publisher=source_id,
                           headline=headline, summary=kw.pop("summary", ""), url=kw.pop("url", "https://example.com/n/1"),
                           published_at=now - timedelta(minutes=minutes_ago), first_seen_at=now, ticker=ticker,
                           tickers_mentioned=[ticker] if ticker else [], source_credibility=82, status=status,
                           evidence=[], counterarguments=[], score_breakdown={}, **kw)
        s.add(ev)
        s.flush()
        return ev.id
