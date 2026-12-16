"""Alpaca PAPER broker client (direct authenticated REST) and the paper-only safety gate.

There is no live-trading code path. The trading base URL is validated against a single
approved constant before any client is constructed.
"""
from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Protocol

import httpx

from .settings import APPROVED_DATA_URL, APPROVED_TRADING_URL, STARTING_CAPITAL, Settings

log = logging.getLogger("anchorline.broker")


class PaperSafetyError(RuntimeError):
    pass


def validate_paper_endpoint(url: str) -> str:
    """Return the approved URL or raise. Accepts only the exact paper endpoint (optional trailing slash)."""
    normalised = (url or "").strip().rstrip("/")
    if normalised != APPROVED_TRADING_URL:
        raise PaperSafetyError(
            "Trading endpoint rejected: only https://paper-api.alpaca.markets is permitted. "
            "Live or unknown endpoints are never used.")
    return APPROVED_TRADING_URL


_SECRET_RE = re.compile(r"(APCA-API-(KEY-ID|SECRET-KEY)[\"']?\s*[:=]\s*[\"']?)[^\s\"',}]+", re.I)


def scrub(text: str, settings: Settings | None = None) -> str:
    """Remove credentials from any string before it is logged, stored or displayed."""
    t = _SECRET_RE.sub(r"\1[REDACTED]", str(text))
    if settings is not None:
        for secret in (settings.apca_key_id, settings.apca_secret, settings.smtp_password, settings.imap_password,
                       settings.anthropic_api_key, settings.resend_api_key, settings.session_secret):
            if secret and len(secret) >= 6:
                t = t.replace(secret, "[REDACTED]")
    return t


class BrokerError(RuntimeError):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class Broker(Protocol):
    is_mock: bool
    def get_account(self) -> dict: ...
    def get_clock(self) -> dict: ...
    def get_calendar(self, start: date, end: date) -> list[dict]: ...
    def get_positions(self) -> list[dict]: ...
    def list_orders(self, status: str = "open", limit: int = 500, after: str | None = None) -> list[dict]: ...
    def get_order(self, order_id: str) -> dict: ...
    def get_order_by_client_id(self, client_order_id: str) -> dict | None: ...
    def submit_order(self, **kwargs: Any) -> dict: ...
    def cancel_order(self, order_id: str) -> None: ...
    def get_asset(self, symbol: str) -> dict | None: ...
    def get_fill_activities(self, after: str | None = None) -> list[dict]: ...
    def get_portfolio_history(self, period: str = "1W", timeframe: str = "15Min") -> dict: ...
    def get_snapshot(self, symbol: str) -> dict | None: ...
    def get_daily_bars(self, symbol: str, days: int = 30) -> list[dict]: ...
    def get_news(self, after: datetime | None = None, limit: int = 50, symbols: list[str] | None = None) -> list[dict]: ...


class AlpacaPaperBroker:
    is_mock = False

    def __init__(self, settings: Settings, timeout: float = 15.0):
        self.base = validate_paper_endpoint(settings.apca_base_url)
        if not (settings.apca_key_id and settings.apca_secret):
            raise PaperSafetyError("Alpaca paper credentials are missing; trading disabled.")
        self.settings = settings
        self.feed = settings.apca_data_feed or "iex"
        headers = {"APCA-API-KEY-ID": settings.apca_key_id, "APCA-API-SECRET-KEY": settings.apca_secret}
        self._t = httpx.Client(base_url=self.base, headers=headers, timeout=timeout)
        self._d = httpx.Client(base_url=APPROVED_DATA_URL, headers=headers, timeout=timeout)

    # -- low level -----------------------------------------------------------
    def _req(self, client: httpx.Client, method: str, path: str, **kw: Any) -> Any:
        # Bounded retries with backoff for idempotent GETs only. Order POST/DELETE are never retried blindly.
        attempts = 3 if method == "GET" else 1
        for i in range(attempts):
            try:
                r = client.request(method, path, **kw)
            except httpx.TimeoutException as e:
                if i + 1 < attempts:
                    time.sleep(0.5 * (2 ** i))
                    continue
                raise BrokerError(f"timeout calling {method} {path}", None) from e
            except httpx.HTTPError as e:
                if i + 1 < attempts:
                    time.sleep(0.5 * (2 ** i))
                    continue
                raise BrokerError(scrub(f"network error calling {method} {path}: {e}", self.settings)) from e
            if r.status_code in (429, 500, 502, 503, 504) and i + 1 < attempts:
                time.sleep(float(r.headers.get("Retry-After", 0.5 * (2 ** i))) if r.headers.get("Retry-After", "").isdigit()
                           else 0.5 * (2 ** i))
                continue
            break
        if r.status_code in (401, 403):
            raise BrokerError(f"{method} {path} -> HTTP {r.status_code}: API key rejected or not permitted", r.status_code)
        if r.status_code == 404:
            return None
        if r.status_code >= 400:
            raise BrokerError(scrub(f"{method} {path} -> HTTP {r.status_code}: {r.text[:400]}", self.settings),
                              r.status_code)
        if not r.content:
            return {}
        return r.json()

    # -- trading API ---------------------------------------------------------
    def get_account(self) -> dict:
        return self._req(self._t, "GET", "/v2/account")

    def get_clock(self) -> dict:
        return self._req(self._t, "GET", "/v2/clock")

    def get_calendar(self, start: date, end: date) -> list[dict]:
        return self._req(self._t, "GET", "/v2/calendar", params={"start": start.isoformat(), "end": end.isoformat()}) or []

    def get_positions(self) -> list[dict]:
        return self._req(self._t, "GET", "/v2/positions") or []

    def list_orders(self, status: str = "open", limit: int = 500, after: str | None = None) -> list[dict]:
        params: dict[str, Any] = {"status": status, "limit": limit, "direction": "desc"}
        if after:
            params["after"] = after
        return self._req(self._t, "GET", "/v2/orders", params=params) or []

    def get_order(self, order_id: str) -> dict:
        return self._req(self._t, "GET", f"/v2/orders/{order_id}")

    def get_order_by_client_id(self, client_order_id: str) -> dict | None:
        return self._req(self._t, "GET", "/v2/orders:by_client_order_id", params={"client_order_id": client_order_id})

    def submit_order(self, **kwargs: Any) -> dict:
        body = {k: (str(v) if k in ("qty", "limit_price") else v) for k, v in kwargs.items() if v is not None}
        return self._req(self._t, "POST", "/v2/orders", json=body)

    def cancel_order(self, order_id: str) -> None:
        self._req(self._t, "DELETE", f"/v2/orders/{order_id}")

    def get_asset(self, symbol: str) -> dict | None:
        return self._req(self._t, "GET", f"/v2/assets/{symbol}")

    def get_fill_activities(self, after: str | None = None) -> list[dict]:
        params: dict[str, Any] = {"direction": "desc", "page_size": 100}
        if after:
            params["after"] = after
        return self._req(self._t, "GET", "/v2/account/activities/FILL", params=params) or []

    def get_portfolio_history(self, period: str = "1W", timeframe: str = "15Min") -> dict:
        return self._req(self._t, "GET", "/v2/account/portfolio/history",
                         params={"period": period, "timeframe": timeframe, "extended_hours": "false"}) or {}

    # -- market data API -----------------------------------------------------
    def get_snapshot(self, symbol: str) -> dict | None:
        return self._req(self._d, "GET", f"/v2/stocks/{symbol}/snapshot", params={"feed": self.feed})

    def get_daily_bars(self, symbol: str, days: int = 30) -> list[dict]:
        # Free plans may query consolidated (SIP) history older than 15 minutes.
        end = datetime.now(timezone.utc) - timedelta(minutes=16)
        start = end - timedelta(days=days * 1.6 + 5)
        for feed in ("sip", self.feed):
            try:
                data = self._req(self._d, "GET", f"/v2/stocks/{symbol}/bars",
                                 params={"timeframe": "1Day", "start": start.isoformat(), "end": end.isoformat(),
                                         "feed": feed, "limit": 1000, "adjustment": "raw"})
                bars = (data or {}).get("bars") or []
                if bars:
                    for b in bars:
                        b["_feed"] = feed
                    return bars[-days:]
            except BrokerError:
                continue
        return []

    def get_news(self, after: datetime | None = None, limit: int = 50, symbols: list[str] | None = None) -> list[dict]:
        params: dict[str, Any] = {"limit": limit, "sort": "desc", "include_content": "false"}
        if symbols:
            params["symbols"] = ",".join(symbols)
        if after:
            params["start"] = after.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        data = self._req(self._d, "GET", "/v1beta1/news", params=params)
        return (data or {}).get("news") or []


@dataclass
class SafetyResult:
    ok: bool
    checks: list[dict]
    account_summary: dict

    @property
    def reason(self) -> str:
        return "; ".join(c["detail"] for c in self.checks if not c["ok"]) or "all checks passed"


def startup_safety_check(settings: Settings, broker_factory=None) -> tuple[SafetyResult, Broker | None]:
    """Authenticate and verify the paper account. On any failure trading is disabled."""
    checks: list[dict] = []

    def add(name: str, ok: bool, detail: str) -> None:
        checks.append({"check": name, "ok": ok, "detail": detail})

    try:
        validate_paper_endpoint(settings.apca_base_url)
        add("paper_endpoint", True, f"Trading endpoint is the approved paper endpoint ({APPROVED_TRADING_URL})")
    except PaperSafetyError as e:
        add("paper_endpoint", False, str(e))
        return SafetyResult(False, checks, {}), None

    if not (settings.apca_key_id and settings.apca_secret):
        add("credentials", False, "Alpaca paper API credentials are not configured")
        return SafetyResult(False, checks, {}), None
    add("credentials", True, "Alpaca paper credentials present (values never displayed)")

    try:
        broker = (broker_factory or AlpacaPaperBroker)(settings)
        acct = broker.get_account()
    except Exception as e:  # noqa: BLE001
        add("account_access", False, scrub(f"Account could not be queried: {e}", settings))
        return SafetyResult(False, checks, {}), None
    if not acct:
        add("account_access", False, "Account query returned nothing")
        return SafetyResult(False, checks, {}), None
    add("account_access", True, "Account authenticated")

    acct_no = str(acct.get("account_number", ""))
    is_paper = acct_no.upper().startswith("PA")
    add("paper_account", is_paper,
        "Account number has Alpaca paper prefix 'PA'" if is_paper else "Account number does not look like a paper account")
    blocked = bool(acct.get("trading_blocked") or acct.get("account_blocked"))
    add("not_blocked", not blocked, "Account not blocked" if not blocked else "Account or trading is blocked")
    equity = float(acct.get("equity") or 0)
    near = 0.5 * STARTING_CAPITAL <= equity <= 1.5 * STARTING_CAPITAL
    add("equity_plausible", near, f"Equity ${equity:,.2f} vs expected ~${STARTING_CAPITAL:,.0f}"
        + ("" if near else " — outside the plausible band for this pilot"))
    cash = float(acct.get("cash") or 0)
    bp = float(acct.get("buying_power") or 0)
    add("cash_available", cash > 0 and bp > 0, f"Cash ${cash:,.2f}, buying power ${bp:,.2f}")
    try:
        clock = broker.get_clock()
        add("market_clock", bool(clock and "is_open" in clock), f"Market clock reachable (is_open={clock.get('is_open')})")
    except Exception as e:  # noqa: BLE001
        add("market_clock", False, scrub(f"Market clock unavailable: {e}", settings))

    summary = {"account_number_suffix": acct_no[-4:], "status": acct.get("status"), "equity": equity, "cash": cash,
               "buying_power": bp, "currency": acct.get("currency"), "is_paper": is_paper}
    ok = all(c["ok"] for c in checks)
    return SafetyResult(ok, checks, summary), (broker if ok else None)
