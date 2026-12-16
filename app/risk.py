"""Independent risk engine. Pure functions over broker state; no AI input can bypass it."""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime

from . import settings as S
from .runtime_config import PilotConfig

ALLOWED_EXCHANGES = {"NYSE", "NASDAQ", "ARCA", "AMEX", "BATS", "NYSEARCA"}


@dataclass
class MarketState:
    is_open: bool
    now: datetime
    session_close: datetime | None
    is_final_pilot_session: bool = False


@dataclass
class AccountState:
    equity: float
    cash: float
    buying_power: float
    last_equity: float            # prior session close equity (Alpaca)
    peak_equity: float
    positions: dict[str, float]   # symbol -> market value (long)
    pending_buys: dict[str, float]  # symbol -> notional of open buy orders


@dataclass
class QuoteState:
    bid: float
    ask: float
    quote_time: datetime | None
    avg_dollar_volume: float
    prev_close: float | None


@dataclass
class SystemFlags:
    trading_enabled: bool = True          # paper safety check
    db_ok: bool = True
    reconciliation_ok: bool = True
    data_ok: bool = True
    critical_dependency_ok: bool = True
    reasons: list[str] = field(default_factory=list)


@dataclass
class RiskDecision:
    approved: bool
    qty: int
    limit_price: float | None
    notional: float
    checks: list[dict]

    @property
    def rejections(self) -> list[str]:
        return [c["detail"] for c in self.checks if not c["ok"]]


def circuit_breakers(cfg: PilotConfig, acct: AccountState | None, flags: SystemFlags) -> list[str]:
    reasons = []
    if not flags.trading_enabled:
        reasons.append("Paper-trading safety check failed or credentials missing")
    if not flags.db_ok:
        reasons.append("Database unavailable")
    if not flags.reconciliation_ok:
        reasons.append("Order/position reconciliation discrepancy unresolved")
    if not flags.data_ok:
        reasons.append("Market data stale or unavailable")
    if not flags.critical_dependency_ok:
        reasons.append("Critical external dependency unavailable")
    reasons.extend(flags.reasons)
    if acct is not None:
        if acct.last_equity > 0:
            day = (acct.equity - acct.last_equity) / acct.last_equity * 100
            if day <= -cfg.daily_loss_limit_pct:
                reasons.append(f"Daily loss circuit breaker: {day:.2f}% ≤ -{cfg.daily_loss_limit_pct}%")
        base = max(acct.peak_equity, S.STARTING_CAPITAL)
        dd = (acct.equity - base) / base * 100
        if dd <= -cfg.max_drawdown_pct:
            reasons.append(f"Max drawdown circuit breaker: {dd:.2f}% ≤ -{cfg.max_drawdown_pct}%")
    return reasons


def evaluate_entry(*, symbol: str, cfg: PilotConfig, acct: AccountState, market: MarketState, quote: QuoteState | None,
                   asset: dict | None, flags: SystemFlags, open_trade_symbols: set[str], open_position_count: int,
                   sector: str | None = None, cost_buffer_pct: float = 0.1) -> RiskDecision:
    checks: list[dict] = []

    def chk(name: str, ok: bool, detail: str) -> bool:
        checks.append({"check": name, "ok": bool(ok), "detail": detail})
        return ok

    symbol = symbol.upper()
    chk("not_paused", not cfg.trading_paused, "Trading is not paused" if not cfg.trading_paused else "Trading is paused by configuration")
    chk("entries_enabled", cfg.new_entries_enabled,
        "New entries enabled" if cfg.new_entries_enabled else "New entries disabled by configuration")
    cb = circuit_breakers(cfg, acct, flags)
    chk("circuit_breakers", not cb, "No circuit breaker active" if not cb else "Circuit breaker: " + "; ".join(cb))
    chk("market_open", market.is_open, "Market is open" if market.is_open else "Market is closed — no regular-hours entry")
    if market.session_close:
        mins = (market.session_close - market.now).total_seconds() / 60
        chk("entry_cutoff", mins >= cfg.entry_cutoff_minutes,
            f"{mins:.0f} min to close (cutoff {cfg.entry_cutoff_minutes})" if mins >= cfg.entry_cutoff_minutes
            else f"Only {mins:.0f} min to close; entry cutoff is {cfg.entry_cutoff_minutes} min")
        if market.is_final_pilot_session:
            ok = mins >= cfg.entry_cutoff_minutes + 30
            chk("final_session", ok, "Final pilot session: position can still be closed today" if ok
                else "Final pilot session: too late to open and close within the session")
    chk("not_excluded", symbol not in cfg.excluded_symbols,
        "Symbol not excluded" if symbol not in cfg.excluded_symbols else f"{symbol} is on the exclusion list")
    if cfg.allowed_sectors:
        ok = bool(sector) and any(a.lower() in (sector or "").lower() for a in cfg.allowed_sectors)
        chk("sector_allowed", ok, f"Sector '{sector}' allowed" if ok else
            f"Sector '{sector or 'unknown'}' not in allowed sectors {cfg.allowed_sectors}")

    # Asset eligibility
    if asset is None:
        chk("asset_known", False, "Asset not found at Alpaca")
    else:
        chk("asset_tradable", bool(asset.get("tradable")) and asset.get("status") == "active",
            "Asset active and tradable" if asset.get("tradable") else "Asset not tradable")
        chk("us_equity", asset.get("class") == "us_equity", f"Asset class {asset.get('class')}")
        exch = str(asset.get("exchange", "")).upper()
        chk("listed_exchange", exch in ALLOWED_EXCHANGES, f"Listed on {exch}" if exch in ALLOWED_EXCHANGES
            else f"Exchange {exch} not eligible (OTC/other)")
        name = str(asset.get("name", "")).lower()
        is_etf = any(w in name for w in (" etf", "trust", "fund", "ishares", "spdr", "invesco qqq"))
        if is_etf and not cfg.allow_etfs:
            chk("no_etf", False, "ETFs/funds not permitted in this pilot")
        chk("no_complex", not any(w in name for w in ("warrant", " rights", " units", "preferred", "notes due")),
            "Common stock" if not any(w in name for w in ("warrant", " rights", " units", "preferred")) else "Not common stock")

    # Quote quality and liquidity
    price = None
    if quote is None:
        chk("quote_available", False, "No quote available")
    else:
        age = (market.now - quote.quote_time).total_seconds() if quote.quote_time else 1e9
        chk("quote_fresh", age <= cfg.max_quote_age_seconds,
            f"Quote age {age:.0f}s" if age <= cfg.max_quote_age_seconds else f"Quote stale ({age:.0f}s > {cfg.max_quote_age_seconds}s)")
        valid = quote.bid > 0 and quote.ask > 0 and quote.ask >= quote.bid
        chk("quote_valid", valid, "Two-sided quote" if valid else "Invalid or one-sided quote")
        if valid:
            mid = (quote.bid + quote.ask) / 2
            spread = (quote.ask - quote.bid) / mid * 100
            chk("spread", spread <= cfg.max_spread_pct, f"Spread {spread:.2f}%" if spread <= cfg.max_spread_pct
                else f"Spread {spread:.2f}% exceeds {cfg.max_spread_pct}%")
            chk("min_price", mid >= cfg.min_price, f"Price ${mid:.2f}" if mid >= cfg.min_price
                else f"Price ${mid:.2f} below ${cfg.min_price} (penny-stock filter)")
            price = round(quote.ask * (1 + cfg.limit_slippage_pct / 100), 2)
        chk("liquidity", quote.avg_dollar_volume >= cfg.min_avg_dollar_volume,
            f"Avg daily $ volume ${quote.avg_dollar_volume/1e6:,.0f}M" if quote.avg_dollar_volume >= cfg.min_avg_dollar_volume
            else f"Avg daily $ volume ${quote.avg_dollar_volume/1e6:,.1f}M below ${cfg.min_avg_dollar_volume/1e6:,.0f}M")

    # Duplicates and position count
    chk("no_duplicate", symbol not in open_trade_symbols and symbol not in acct.pending_buys,
        "No existing open trade/order for symbol" if (symbol not in open_trade_symbols and symbol not in acct.pending_buys)
        else f"Already holding or ordering {symbol}")
    chk("max_positions", open_position_count < cfg.max_open_positions,
        f"{open_position_count} open positions (max {cfg.max_open_positions})")

    # Sizing against CURRENT equity incl. pending orders
    qty, notional = 0, 0.0
    if price and acct.equity > 0:
        eq = acct.equity
        pending_total = sum(acct.pending_buys.values())
        invested = sum(acct.positions.values())
        existing_sym = acct.positions.get(symbol, 0) + acct.pending_buys.get(symbol, 0)
        cap_pct = min(cfg.max_position_pct, S.HARD_MAX_POSITION_PCT)
        room_position = cap_pct / 100 * eq - existing_sym
        room_exposure = cfg.max_exposure_pct / 100 * eq - invested - pending_total
        room_cash = (acct.cash - pending_total) - cfg.cash_reserve_pct / 100 * eq
        room_bp = acct.buying_power - pending_total
        budget = min(room_position, room_exposure, room_cash / (1 + cost_buffer_pct / 100), room_bp)
        qty = max(0, math.floor(budget / price))
        notional = qty * price
        chk("position_cap", existing_sym + notional <= S.HARD_MAX_POSITION_PCT / 100 * eq + 1e-6 and room_position > price,
            f"Position {(existing_sym + notional)/eq*100:.2f}% of equity (limit {cap_pct}%, hard {S.HARD_MAX_POSITION_PCT}%)")
        chk("exposure_cap", room_exposure > price,
            f"Exposure after trade {(invested + pending_total + notional)/eq*100:.1f}% (max {cfg.max_exposure_pct}%)")
        cash_after = acct.cash - pending_total - notional * (1 + cost_buffer_pct / 100)
        cash_ok = cash_after >= cfg.cash_reserve_pct / 100 * eq and room_cash > price
        chk("cash_reserve", cash_ok,
            f"Cash after trade ${cash_after:,.0f} ≥ {cfg.cash_reserve_pct}% cash reserve (${cfg.cash_reserve_pct/100*eq:,.0f})"
            if cash_ok else f"No room above the {cfg.cash_reserve_pct}% cash reserve (cash ${acct.cash - pending_total:,.0f})")
        chk("buying_power", room_bp >= notional, f"Buying power ${room_bp:,.0f} available")
        chk("qty_positive", qty >= 1, f"Quantity {qty} shares @ ≤ ${price}" if qty >= 1 else "Computed quantity is zero")
    elif price is None:
        chk("sizing", False, "Cannot size without a valid price")

    approved = all(c["ok"] for c in checks)
    return RiskDecision(approved, qty if approved else 0, price, notional if approved else 0.0, checks)


def exit_signal(*, entry_price: float, last_price: float, now: datetime, deadline: datetime | None,
                cfg: PilotConfig, pilot_final_cutoff: datetime | None, bearish_event: bool = False) -> str | None:
    """Return an exit reason or None. Evaluated independently of any AI."""
    if deadline and now >= deadline:
        return "max_holding_period"
    if pilot_final_cutoff and now >= pilot_final_cutoff:
        return "pilot_end"
    if entry_price > 0 and last_price > 0:
        ret = (last_price - entry_price) / entry_price * 100
        if ret <= -cfg.stop_loss_pct:
            return "stop_loss"
        if ret >= cfg.take_profit_pct:
            return "take_profit"
    if bearish_event:
        return "adverse_news"
    return None
