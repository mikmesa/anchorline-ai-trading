from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select

from app import db as dbm
from app.classifier import classify_rules
from app.db import NewsEvent, NewsSource, Order, Trade, session_scope
from app.news_sources import dedupe_key
from app.scoring import WEIGHTS, freshness_score
from tests.conftest import add_event

GOOD = "Apple Q1 EPS $2.40 Beats $2.10 Estimate, Sales $130B Beat $124B Estimate"


# ---------------- NEWS ----------------
def test_weights_sum_to_100():
    assert abs(sum(WEIGHTS.values()) - 1) < 1e-9


def test_classifier_earnings_beat_bullish():
    c = classify_rules(GOOD)
    assert c.sentiment == "bullish" and c.category == "earnings_surprise" and c.confidence >= 80


def test_classifier_guidance_numeric():
    c = classify_rules("Acme Sees FY27 EPS $5.20-$5.40 vs $4.90 Est")
    assert c.sentiment == "bullish" and c.category == "guidance"


def test_classifier_contradictory_is_neutral():
    c = classify_rules("Acme EPS Beats Estimate; Company Lowers Full-Year Guidance")
    assert c.sentiment == "neutral" and any("Contradictory" in x for x in c.counterarguments)


def test_classifier_noise_rejected():
    assert classify_rules("Why Is Apple Stock Moving Today?").noise_reason
    assert classify_rules("INVESTOR ALERT: Pomerantz Law Firm Investigates Claims On Behalf of Investors").noise_reason


def test_dedupe_key_syndicated_copies_match():
    assert dedupe_key("Apple Reports Record Quarter Revenue", "AAPL") == dedupe_key("APPLE reports record quarter revenue!", "AAPL")


def test_freshness():
    assert freshness_score(5, 240) == 100
    assert freshness_score(300, 240) == 0


def test_original_url_retained_and_duplicates_deduped(engine):
    items = [dict(external_id="a:1", feed="alpaca_news", source_id="benzinga", publisher="Benzinga", headline=GOOD,
                  summary="", url="https://www.benzinga.com/x/1", published_at=engine.broker.now - timedelta(minutes=3),
                  tickers=["AAPL"]),
             dict(external_id="a:2", feed="alpaca_news", source_id="benzinga", publisher="Benzinga", headline=GOOD + "!",
                  summary="", url="https://www.benzinga.com/x/2", published_at=engine.broker.now - timedelta(minutes=2),
                  tickers=["AAPL"])]
    assert engine._store_items(items) == 2
    with session_scope() as s:
        evs = s.execute(select(NewsEvent).order_by(NewsEvent.external_id)).scalars().all()
        assert evs[0].url == "https://www.benzinga.com/x/1"
        assert evs[1].duplicate_of == evs[0].id and evs[1].status == "rejected"
    assert engine._store_items(items) == 0   # re-ingesting is idempotent


def _analyse(engine, eid):
    engine.analyse_new_events()
    with session_scope() as s:
        return s.get(NewsEvent, eid)


def test_stale_event_rejected(engine):
    ev = _analyse(engine, add_event(GOOD, minutes_ago=600))
    assert ev.status == "rejected" and "Stale" in ev.rejection_reason


def test_missing_ticker_rejected(engine):
    ev = _analyse(engine, add_event(GOOD, ticker=None))
    assert ev.status == "rejected" and "ticker" in ev.rejection_reason.lower()


def test_weak_source_rejected(engine):
    ev = _analyse(engine, add_event(GOOD, source_id="unverified"))
    assert ev.status == "rejected"


def test_neutral_event_rejected(engine):
    ev = _analyse(engine, add_event("Apple to Host Annual Shareholder Meeting on March 3"))
    assert ev.status == "rejected"


def test_no_event_means_no_trade(engine):
    assert engine.evaluate_candidates() == []
    assert engine.broker.submitted == []


# ---------------- EXECUTION ----------------
def _trade_good(engine):
    eid = add_event(GOOD)
    engine.analyse_new_events()
    tids = engine.evaluate_candidates()
    return eid, tids


def test_order_submitted_and_fill_reconciled(engine):
    eid, tids = _trade_good(engine)
    assert len(tids) == 1
    o = engine.broker.submitted[0]
    assert o["type"] == "limit" and o["client_order_id"].startswith(f"al-{tids[0]}-en")
    with session_scope() as s:
        t = s.get(Trade, tids[0])
        assert t.status == "open" and t.entry_avg_price == 200.0 and t.exit_deadline is not None
        assert t.event_id == eid and t.reasoning
        ev = s.get(NewsEvent, eid)
        assert ev.trade_id == t.id and ev.url.startswith("https://")


def test_contradictory_evidence_blocks_trade(engine):
    add_event("Apple downgraded to Sell at Big Bank", minutes_ago=30, status="bearish_signal",
              external_id="bear", url="https://e.com/b", sentiment="bearish", category="analyst_rating")
    _, tids = _trade_good(engine)
    assert tids == []


def test_unfilled_entry_cancelled_after_timeout(engine, monkeypatch):
    engine.broker.auto_fill = False
    _, tids = _trade_good(engine)
    with session_scope() as s:
        assert s.get(Trade, tids[0]).status == "pending_entry"
        o = s.execute(select(Order)).scalar_one()
        o.created_at = engine.broker.now - timedelta(minutes=30)
    engine.reconcile_orders()
    with session_scope() as s:
        t = s.get(Trade, tids[0])
        assert t.status == "cancelled" and t.entry_qty == 0


def test_partial_fill_then_cancel_keeps_filled_qty(engine):
    engine.broker.auto_fill = False
    _, tids = _trade_good(engine)
    o = engine.broker.submitted[0]
    engine.broker._fill(o, qty=3)
    with session_scope() as s:
        s.execute(select(Order)).scalar_one().created_at = engine.broker.now - timedelta(minutes=30)
    engine.reconcile_orders()   # cancels the remainder
    engine.reconcile_orders()
    with session_scope() as s:
        t = s.get(Trade, tids[0])
        assert t.status == "open" and t.entry_qty == 3


def test_rejected_order_handled(engine):
    engine.broker.fail_next_submit = "reject"
    _, tids = _trade_good(engine)
    with session_scope() as s:
        t = s.get(Trade, tids[0])
        o = s.execute(select(Order)).scalar_one()
        assert o.status == "rejected" and t.status == "cancelled"


def test_timeout_after_accept_does_not_duplicate(engine):
    engine.broker.fail_next_submit = "timeout_after_accept"
    _, tids = _trade_good(engine)
    engine.reconcile_orders()
    assert len(engine.broker.submitted) == 1
    with session_scope() as s:
        o = s.execute(select(Order)).scalar_one()
        assert o.alpaca_order_id and o.status == "filled"
        assert s.get(Trade, tids[0]).status == "open"


def test_timeout_before_accept_never_blind_resubmits(engine):
    engine.broker.fail_next_submit = "timeout_before"
    _, tids = _trade_good(engine)
    assert engine.broker.submitted == []
    with session_scope() as s:
        o = s.execute(select(Order)).scalar_one()
        assert o.status == "unknown"


def test_restart_does_not_duplicate_orders(engine):
    _trade_good(engine)
    # simulate restart: new engine on the same DB and broker, run a full cycle
    from app.engine import Engine
    eng2 = Engine(engine.settings, engine.broker, fetcher=engine.fetcher, safety_ok=True)
    eng2.trading_cycle()
    eng2.trading_cycle()
    assert len(engine.broker.submitted) == 1


def test_full_exit_creates_completed_round_trip_and_learning(engine):
    _, tids = _trade_good(engine)
    engine.broker.prices["AAPL"] = 210.0   # +5% → take profit
    engine.broker.prices["SPY"] = 600.0
    engine.manage_exits()
    with session_scope() as s:
        t = s.get(Trade, tids[0])
        assert t.status == "closed" and t.exit_reason == "take_profit"
        assert t.realized_pnl == round((210 - 200) * t.entry_qty, 2)
        assert t.learning_applied and t.interpretation_correct == "correct"
        src = s.get(NewsSource, "benzinga")
        assert 82 < src.current_credibility <= 85   # bounded step
    from app.metrics import trade_counts
    with session_scope() as s:
        assert trade_counts(s)["completed"] == 1


def test_max_holding_exit_and_pilot_end(engine):
    _, tids = _trade_good(engine)
    with session_scope() as s:
        s.get(Trade, tids[0]).exit_deadline = engine.broker.now - timedelta(minutes=1)
    engine.manage_exits()
    with session_scope() as s:
        t = s.get(Trade, tids[0])
        assert t.status == "closed" and t.exit_reason == "max_holding_period"
        o = s.execute(select(Order).where(Order.purpose == "exit")).scalar_one()
        assert o.order_type == "market"


def test_pilot_end_liquidation(engine, monkeypatch):
    _, tids = _trade_good(engine)
    monkeypatch.setattr(engine, "pilot_final_cutoff", lambda cfg: engine.broker.now - timedelta(minutes=1))
    engine.manage_exits()
    with session_scope() as s:
        assert s.get(Trade, tids[0]).exit_reason == "pilot_end"


def test_learning_does_not_punish_market_wide_drop(engine):
    _, tids = _trade_good(engine)
    engine.broker.prices["AAPL"] = 195.0   # -2.5% stop
    engine.broker.prices["SPY"] = 580.0    # market -3.3% → stock outperformed
    engine.manage_exits()
    with session_scope() as s:
        t = s.get(Trade, tids[0])
        assert t.exit_reason == "stop_loss" and t.interpretation_correct == "correct"


def test_reconciliation_flags_discrepancy(engine):
    _, tids = _trade_good(engine)
    engine.broker.positions["AAPL"]["qty"] = "1"
    res = engine.reconcile_positions()
    assert res["issues"]
    assert engine.system_flags().reconciliation_ok is False
