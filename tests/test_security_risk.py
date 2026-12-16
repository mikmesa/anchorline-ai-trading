from datetime import date, datetime, timedelta, timezone

import pytest

from app import settings as S
from app.broker import PaperSafetyError, scrub, startup_safety_check, validate_paper_endpoint
from app.market_calendar import TradingCalendar, exit_deadline, parse_calendar
from app.risk import AccountState, MarketState, QuoteState, SystemFlags, circuit_breakers, evaluate_entry, exit_signal
from app.runtime_config import PilotConfig
from tests.conftest import MockBroker

NOW = datetime(2026, 12, 16, 16, 0, tzinfo=timezone.utc)


# ---------------- SECURITY ----------------
def test_paper_endpoint_accepted():
    assert validate_paper_endpoint("https://paper-api.alpaca.markets") == S.APPROVED_TRADING_URL
    assert validate_paper_endpoint("https://paper-api.alpaca.markets/") == S.APPROVED_TRADING_URL


@pytest.mark.parametrize("url", ["https://api.alpaca.markets", "http://paper-api.alpaca.markets",
                                 "https://paper-api.alpaca.markets.evil.com", "https://api.alpaca.markets/v2", ""])
def test_live_or_unknown_endpoint_rejected(url):
    with pytest.raises(PaperSafetyError):
        validate_paper_endpoint(url)


def test_missing_credentials_disable_trading(monkeypatch):
    monkeypatch.delenv("APCA_API_KEY_ID", raising=False)
    monkeypatch.delenv("APCA_API_SECRET_KEY", raising=False)
    res, broker = startup_safety_check(S.Settings())
    assert not res.ok and broker is None
    assert any(c["check"] == "credentials" and not c["ok"] for c in res.checks)


def test_live_endpoint_disables_trading_even_with_keys(monkeypatch):
    monkeypatch.setenv("APCA_API_KEY_ID", "PKTESTKEY123")
    monkeypatch.setenv("APCA_API_SECRET_KEY", "secretsecret")
    monkeypatch.setenv("APCA_API_BASE_URL", "https://api.alpaca.markets")
    res, broker = startup_safety_check(S.Settings(), broker_factory=lambda s: MockBroker())
    assert not res.ok and broker is None


def test_non_paper_account_rejected(monkeypatch):
    monkeypatch.setenv("APCA_API_KEY_ID", "PKTESTKEY123")
    monkeypatch.setenv("APCA_API_SECRET_KEY", "secretsecret")
    monkeypatch.setenv("APCA_API_BASE_URL", "https://paper-api.alpaca.markets")
    b = MockBroker()
    b.account["account_number"] = "LIVE999"
    res, broker = startup_safety_check(S.Settings(), broker_factory=lambda s: b)
    assert not res.ok and broker is None


def test_paper_account_passes(monkeypatch):
    monkeypatch.setenv("APCA_API_KEY_ID", "PKTESTKEY123")
    monkeypatch.setenv("APCA_API_SECRET_KEY", "secretsecret")
    res, broker = startup_safety_check(S.Settings(), broker_factory=lambda s: MockBroker())
    assert res.ok and broker is not None
    assert "secretsecret" not in str(res.checks) and "PKTESTKEY123" not in str(res.account_summary)


def test_scrub_removes_secrets(monkeypatch):
    monkeypatch.setenv("APCA_API_SECRET_KEY", "supersecretvalue")
    st = S.Settings()
    assert "supersecretvalue" not in scrub("error with supersecretvalue in it", st)
    assert "abc123" not in scrub('{"APCA-API-SECRET-KEY": "abc123"}')


# ---------------- RISK ----------------
def cfg(**kw):
    return PilotConfig(**kw)


def acct(equity=100_000, cash=100_000, positions=None, pending=None, last=100_000, peak=100_000):
    return AccountState(equity=equity, cash=cash, buying_power=2 * cash, last_equity=last, peak_equity=peak,
                        positions=positions or {}, pending_buys=pending or {})


MKT = MarketState(is_open=True, now=NOW, session_close=NOW + timedelta(hours=5))
ASSET = {"tradable": True, "status": "active", "class": "us_equity", "exchange": "NASDAQ", "name": "Apple Inc. Common Stock"}


def q(px=100.0, age=5, adv=500e6):
    return QuoteState(bid=px - 0.02, ask=px + 0.02, quote_time=NOW - timedelta(seconds=age), avg_dollar_volume=adv, prev_close=px)


def run(c=None, a=None, quote=None, flags=None, market=MKT, open_syms=None, asset=ASSET):
    return evaluate_entry(symbol="AAPL", cfg=c or cfg(), acct=a or acct(), market=market, quote=quote or q(),
                          asset=asset, flags=flags or SystemFlags(), open_trade_symbols=open_syms or set(),
                          open_position_count=len(open_syms or ()))


def test_normal_entry_sized_at_target():
    d = run()
    assert d.approved, d.rejections
    assert d.notional <= 5_000 + 1e-6 and d.notional > 4_800


def test_ten_percent_hard_cap_even_if_config_tries():
    with pytest.raises(Exception):
        PilotConfig(max_position_pct=15)
    d = run(c=cfg(max_position_pct=10), a=acct(positions={"AAPL": 9_950}))
    assert not d.approved   # existing position leaves no room under 10%


def test_cash_reserve_enforced():
    d = run(a=acct(equity=100_000, cash=20_050, positions={"MSFT": 50_000}))
    assert not d.approved
    assert any("cash reserve" in r.lower() for r in d.rejections)
    # near the reserve the order is sized DOWN so cash never drops below 20%
    d2 = run(a=acct(equity=100_000, cash=21_000, positions={"MSFT": 50_000}))
    assert d2.approved and 21_000 - d2.notional * 1.001 >= 20_000


def test_pending_orders_count_toward_exposure():
    d = run(c=cfg(max_exposure_pct=60), a=acct(cash=100_000, positions={"MSFT": 30_000}, pending={"NVDA": 29_950}))
    assert not d.approved
    assert any("Exposure" in r for r in d.rejections)
    d2 = run(c=cfg(max_exposure_pct=60), a=acct(cash=100_000, positions={"MSFT": 30_000}, pending={"NVDA": 28_000}))
    assert d2.approved and 30_000 + 28_000 + d2.notional <= 60_000


def test_pending_same_symbol_is_duplicate():
    d = run(a=acct(pending={"AAPL": 1000}))
    assert not d.approved and any("Already" in r for r in d.rejections)


def test_stale_quote_blocks_trade():
    d = run(quote=q(age=600))
    assert not d.approved and any("stale" in r.lower() for r in d.rejections)


def test_stale_market_data_flag_blocks():
    d = run(flags=SystemFlags(data_ok=False))
    assert not d.approved


def test_daily_loss_circuit_breaker():
    reasons = circuit_breakers(cfg(daily_loss_limit_pct=2), acct(equity=97_500, last=100_000), SystemFlags())
    assert any("Daily loss" in r for r in reasons)
    d = run(a=acct(equity=97_500, cash=97_500, last=100_000))
    assert not d.approved


def test_drawdown_circuit_breaker():
    assert any("drawdown" in r for r in circuit_breakers(cfg(max_drawdown_pct=5), acct(equity=94_000, last=94_000), SystemFlags()))


def test_market_closed_no_entry():
    d = run(market=MarketState(is_open=False, now=NOW, session_close=None))
    assert not d.approved


def test_illiquid_and_penny_rejected():
    assert not run(quote=q(adv=1e6)).approved
    assert not run(quote=q(px=2.0)).approved


def test_otc_rejected():
    assert not run(asset={**ASSET, "exchange": "OTC"}).approved


def test_paused_blocks_entries():
    assert not run(c=cfg(trading_paused=True)).approved
    assert not run(c=cfg(new_entries_enabled=False)).approved


def test_reconciliation_issue_blocks():
    assert not run(flags=SystemFlags(reconciliation_ok=False)).approved


def test_final_session_late_entry_blocked():
    m = MarketState(is_open=True, now=NOW, session_close=NOW + timedelta(minutes=70), is_final_pilot_session=True)
    assert not run(market=m).approved


# --------------- HOLDING PERIOD ---------------
def cal():
    b = MockBroker()
    return TradingCalendar(parse_calendar(b.get_calendar(date(2026, 12, 1), date(2026, 12, 31))))


def test_max_holding_period_counts_entry_day():
    sess, deadline = exit_deadline(cal(), date(2026, 12, 14), 3, 15, date(2026, 12, 31))
    assert sess.day == date(2026, 12, 16)   # Mon entry → Wed is day 3
    assert deadline == sess.close_utc - timedelta(minutes=15)


def test_holding_period_skips_weekend():
    sess, _ = exit_deadline(cal(), date(2026, 12, 11), 3, 15, date(2026, 12, 31))   # Fri
    assert sess.day == date(2026, 12, 15)


def test_pilot_end_caps_deadline():
    sess, _ = exit_deadline(cal(), date(2026, 12, 17), 3, 15, S.PILOT_END)
    assert sess.day == date(2026, 12, 18)


def test_exit_signals():
    c = cfg(stop_loss_pct=2, take_profit_pct=4)
    assert exit_signal(entry_price=100, last_price=97.9, now=NOW, deadline=None, cfg=c, pilot_final_cutoff=None) == "stop_loss"
    assert exit_signal(entry_price=100, last_price=104.1, now=NOW, deadline=None, cfg=c, pilot_final_cutoff=None) == "take_profit"
    assert exit_signal(entry_price=100, last_price=100, now=NOW, deadline=NOW - timedelta(seconds=1), cfg=c,
                       pilot_final_cutoff=None) == "max_holding_period"
    assert exit_signal(entry_price=100, last_price=100, now=NOW, deadline=None, cfg=c,
                       pilot_final_cutoff=NOW - timedelta(minutes=1)) == "pilot_end"
    assert exit_signal(entry_price=100, last_price=100.5, now=NOW, deadline=None, cfg=c, pilot_final_cutoff=None) is None
