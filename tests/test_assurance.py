"""Tests for the course-alignment layer: evidence sufficiency, kill criteria, learning records, migrations,
backups, configuration revert and the evaluation harness."""
import sqlite3
from datetime import datetime, timedelta, timezone

from sqlalchemy import select

from app import db as dbm
from app.db import (BackupRecord, ConfigHistory, Escalation, KillEvent, LearningRecord, NewsEvent, Trade, kv_get,
                    session_scope)
from app.evidence import EvidenceInput, assess, identity_check, url_check_status
from tests.conftest import add_event
from tests.test_news_execution import GOOD, _trade_good

NOW = datetime(2026, 12, 16, 16, 0, tzinfo=timezone.utc)
ASSET = {"symbol": "AAPL", "name": "Apple Inc. Common Stock", "status": "active"}


def _ev(**kw):
    base = dict(headline="Apple beats estimates and raises guidance", publisher="Benzinga", url="https://x.example/a",
                published_at=NOW - timedelta(minutes=5), now=NOW, ticker="AAPL", tickers_mentioned=["AAPL"],
                text="Apple Inc. reported results", company_name=None, asset=ASSET, source_type="newswire",
                source_credibility=82, min_source_credibility=70, max_event_age_minutes=240, duplicate_of=None,
                sentiment="bullish", counterarguments=[], contradicting_items=[], url_http_status=200)
    base.update(kw)
    return EvidenceInput(**base)


# ---------------------------------------------------------------- evidence sufficiency
def test_evidence_sufficient_when_all_required_checks_pass():
    r = assess(_ev())
    assert r.sufficient and not r.missing


def test_evidence_missing_items_are_named():
    r = assess(_ev(url=None, published_at=None))
    assert not r.sufficient
    assert {"fields_complete", "timestamp_valid", "fresh", "url_reachable"} <= set(r.missing)


def test_identity_rejects_similar_named_company():
    ok, why = identity_check("AAPL", ASSET, "Apple Hospitality REIT, Inc. (NYSE: APLE) raised guidance", None, ["AAPL"])
    assert not ok and "APLE" in why


def test_identity_accepts_exchange_tag_and_sec_name():
    assert identity_check("AAPL", ASSET, "Apple Inc. (NASDAQ: AAPL) today", None, ["AAPL"])[0]
    assert identity_check("AAPL", ASSET, "8-K filing", "APPLE INC", ["AAPL"])[0]


def test_url_status_rules():
    assert not url_check_status("https://x.example/a", 404, None)[0]
    assert url_check_status("https://x.example/a", 403, None)[0]      # exists, restricted
    assert not url_check_status("not a url", None, None)[0]
    assert not url_check_status("https://x.example/a", None, "ConnectError")[0]


def test_engine_stores_evidence_report_on_trade(engine):
    eid, tids = _trade_good(engine)
    assert tids
    with session_scope() as s:
        ev = s.get(NewsEvent, eid)
        assert ev.evidence_report["sufficient"] is True
        assert any(c["check"] == "identity_confirmed" and c["ok"] for c in ev.evidence_report["checks"])


def test_broken_link_blocks_trade_and_escalates(engine):
    engine._check_url = lambda url: (404, None)
    eid = add_event(GOOD)
    engine.analyse_new_events()
    assert engine.evaluate_candidates() == []
    with session_scope() as s:
        ev = s.get(NewsEvent, eid)
        assert ev.status == "rejected" and "url_reachable" in ev.rejection_reason
        assert s.execute(select(Escalation).where(Escalation.kind == "insufficient_evidence")).scalars().first()


# ---------------------------------------------------------------- kill criteria
def test_position_limit_breach_pauses_entries_but_not_exits(engine):
    from app.safety_state import evaluate_kill_criteria, orders_allowed
    acct = {"equity": "100000", "cash": "50000", "last_equity": "100000"}
    pos = [{"symbol": "AAPL", "market_value": "11000"}]
    state = evaluate_kill_criteria(engine, acct, pos, market_open=True)
    assert state["position_limit_breach"]["level"] == "pause_entries"
    with session_scope() as s:
        assert orders_allowed(s)        # exits remain possible
    assert any("position_limit_breach" in r for r in engine.system_flags().reasons)
    # auto-recovery when the condition clears
    state = evaluate_kill_criteria(engine, acct, [{"symbol": "AAPL", "market_value": "5000"}], market_open=True)
    assert "position_limit_breach" not in state
    with session_scope() as s:
        states = [k.state for k in s.execute(select(KillEvent).where(KillEvent.criterion == "position_limit_breach"))
                  .scalars()]
        assert states == ["triggered", "cleared"]


def test_wrong_environment_is_shutdown(engine):
    from app.safety_state import evaluate_kill_criteria, orders_allowed
    engine.safety_ok = False
    evaluate_kill_criteria(engine, None, [], market_open=False)
    with session_scope() as s:
        assert not orders_allowed(s)


def test_kill_switch_env_blocks_entries(engine, monkeypatch):
    from app.safety_state import evaluate_kill_criteria
    monkeypatch.setenv("KILL_SWITCH", "true")
    evaluate_kill_criteria(engine, {"equity": "100000", "cash": "100000", "last_equity": "100000"}, [], True)
    eid = add_event(GOOD)
    engine.analyse_new_events()
    assert engine.evaluate_candidates() == []
    with session_scope() as s:
        assert "manual_kill_switch" in s.get(NewsEvent, eid).rejection_reason


def test_manual_reset_via_resume_email(engine):
    from app.safety_state import manual_criteria_reset, set_kill
    with session_scope() as s:
        set_kill(s, "repeated_order_failures", True, "3 failures")
        assert manual_criteria_reset(s, "email:test") == ["repeated_order_failures"]
        assert "repeated_order_failures" not in (kv_get(s, "kill_state") or {})


# ---------------------------------------------------------------- learning
def test_learning_record_separates_dimensions(engine):
    _, tids = _trade_good(engine)
    engine.broker.prices["AAPL"] = 210.0
    engine.broker.prices["SPY"] = 600.0
    engine.manage_exits()
    with session_scope() as s:
        rec = s.execute(select(LearningRecord).where(LearningRecord.trade_id == tids[0])).scalar_one()
        assert rec.directional_accuracy == "correct" and rec.trade_performance == "win"
        assert rec.market_condition == "flat" and rec.signal == "as_expected"
        assert rec.source_factual_accuracy in ("not_disputed", "contradicted", "unknown")


def test_category_adjustment_is_bounded():
    from app.learning import CATEGORY_MAX_ADJ, retrieve_adjustment
    with session_scope() as s:
        for i in range(40):
            s.add(LearningRecord(trade_id=f"t{i}", symbol="X", category="earnings", signal="direction_wrong",
                                 source_factual_accuracy="not_disputed", classification_accuracy="unconfirmed",
                                 directional_accuracy="incorrect", trade_performance="loss", market_condition="flat"))
        s.flush()
        adj, note = retrieve_adjustment(s, "earnings", None)
        assert -CATEGORY_MAX_ADJ <= adj < 0 and "0/40" in note


# ---------------------------------------------------------------- config revert
def test_revert_last_configuration_change(fresh_db):
    from app.runtime_config import apply_changes, load_config
    with session_scope() as s:
        load_config(s)
        apply_changes(s, {"max_position_pct": 4.0}, "test", "lower")
        cfg, ver = load_config(s)
        assert cfg.max_position_pct == 4.0
        prev = s.execute(select(ConfigHistory).order_by(ConfigHistory.version.desc()).offset(1).limit(1)).scalar_one()
        apply_changes(s, {"max_position_pct": prev.config["max_position_pct"]}, "test", "revert")
        cfg2, ver2 = load_config(s)
        assert cfg2.max_position_pct == 5.0 and ver2 == ver + 1    # revert is itself a new version


def test_revert_email_parsed():
    from app.commands import parse_instructions
    r = parse_instructions("x", "Please undo the last configuration change.")
    assert [(i.key, i.value) for i in r.instructions] == [("__revert__", True)]


# ---------------------------------------------------------------- migrations and backups
def test_additive_migration_adds_missing_column(tmp_path):
    p = tmp_path / "old.db"
    with sqlite3.connect(p) as c:
        c.execute("CREATE TABLE news_events (id VARCHAR(32) PRIMARY KEY, external_id VARCHAR(300), "
                  "headline TEXT)")
        c.execute("INSERT INTO news_events (id, external_id, headline) VALUES ('a', 'b', 'kept')")
    dbm.init_db(f"sqlite:///{p}")
    with sqlite3.connect(p) as c:
        cols = {r[1] for r in c.execute("PRAGMA table_info(news_events)")}
        assert {"evidence_report", "quality_flags"} <= cols
        assert c.execute("SELECT headline FROM news_events").fetchone()[0] == "kept"


def test_backup_restore_verified(fresh_db):
    from app.safety_state import create_and_verify_backup
    add_event("Some headline")
    r = create_and_verify_backup()
    assert r["verified"] and r["integrity"] == "ok" and r["restored_counts"]["news_events"] == 1
    with session_scope() as s:
        assert s.execute(select(BackupRecord)).scalar_one().status == "verified"


# ---------------------------------------------------------------- evaluation harness
def test_evaluation_harness_has_no_critical_failures(fresh_db):
    from app.evaluation import run_suite
    res = run_suite(trigger="pytest")
    assert res["critical_failed"] == 0, [r for r in res["results"] if not r["passed"]]
    assert res["deterministic"]
    types = {r["case_type"] for r in res["results"]}
    assert {"positive", "negative", "boundary", "missing_info", "contradictory", "wrong_identity", "stale",
            "adversarial"} <= types


# ---------------------------------------------------------------- safety re-check after a failed boot
def _boot_engine(monkeypatch, failing_factory, **env):
    from app import settings as S
    from app.engine import Engine
    for k, v in {"APCA_API_KEY_ID": "k", "APCA_API_SECRET_KEY": "s", **env}.items():
        monkeypatch.setenv(k, v)
    S.reset_settings()
    import app.engine as E
    monkeypatch.setattr(E, "startup_safety_check", lambda st, f=None: __import__("app.broker", fromlist=["x"])
                        .startup_safety_check(st, f or failing_factory))
    return Engine.create(S.get_settings())


class _Down:
    def __init__(self, st):
        pass

    def get_account(self):
        from app.broker import BrokerError
        raise BrokerError("timeout calling GET /v2/account", None)


def test_transient_outage_at_boot_recovers_without_restart(fresh_db, monkeypatch):
    from app.safety_state import active_kills
    from tests.conftest import MockBroker
    eng = _boot_engine(monkeypatch, _Down)
    assert eng.broker is None and not eng.safety_ok
    with session_scope() as s:
        assert "wrong_environment" in active_kills(s)
    good = MockBroker()
    r = eng.recheck_safety(lambda st: good)
    assert r["ok"] and eng.broker is good and eng.safety_ok and eng.fetcher.broker is good
    with session_scope() as s:
        assert "wrong_environment" not in active_kills(s)
        assert kv_get(s, "safety_check")["ok"] is True


def test_recheck_is_throttled_and_stays_closed_on_failure(fresh_db, monkeypatch):
    eng = _boot_engine(monkeypatch, _Down)
    assert eng.recheck_safety(_Down)["ok"] is False
    assert eng.recheck_safety(_Down) == {"skipped": "retry backoff"}
    assert eng.broker is None and not eng.safety_ok


def test_recheck_never_enables_live_endpoint_or_non_paper_account(fresh_db, monkeypatch):
    from tests.conftest import MockBroker
    eng = _boot_engine(monkeypatch, _Down, APCA_API_BASE_URL="https://api.alpaca.markets")
    calls = []
    assert "configuration problem" in eng.recheck_safety(lambda st: calls.append(1) or MockBroker())["skipped"]
    assert calls == [] and eng.broker is None
    # paper URL, but the account is not a paper account → stays disabled after retry
    eng2 = _boot_engine(monkeypatch, _Down, APCA_API_BASE_URL="https://paper-api.alpaca.markets")
    live = MockBroker()
    live.account["account_number"] = "123456789"
    eng2._last_safety_retry = None
    assert eng2.recheck_safety(lambda st: live)["ok"] is False and eng2.broker is None


# ---------------------------------------------------------------- serverless cron tick
def test_cron_tick_requires_secret_and_runs_due_jobs_once(fresh_db, monkeypatch):
    from fastapi.testclient import TestClient

    from app import settings as S
    for k, v in {"SERVERLESS": "true", "CRON_SECRET": "tick-secret-123", "SESSION_SECRET": "x" * 32}.items():
        monkeypatch.setenv(k, v)
    S.reset_settings()
    from app import web
    web.RUNTIME.update(engine=None, runtime=None)
    from app.jobs import Runtime
    monkeypatch.setattr(Runtime, "job_table", lambda self: [("heartbeat", self.job_heartbeat, 60, 0)])
    with TestClient(web.create_app()) as c:
        assert c.get("/api/cron/tick").status_code == 403
        assert c.get("/api/cron/tick", headers={"Authorization": "Bearer wrong"}).status_code == 403
        r = c.get("/api/cron/tick", headers={"Authorization": "Bearer tick-secret-123"})
        assert r.status_code == 200 and "heartbeat" in r.json()["ran"]
        assert c.get("/api/cron/tick", headers={"x-cron-secret": "tick-secret-123"}).json()["ran"] == {}
        assert c.get("/health").json()["scheduler_mode"] == "cron tick every minute"
    web.RUNTIME.update(engine=None, runtime=None)


def test_vercel_refuses_to_start_on_sqlite(monkeypatch):
    import pytest

    from app import settings as S
    monkeypatch.setenv("VERCEL", "1")
    monkeypatch.setenv("DATABASE_URL", "sqlite:///./data/x.db")
    S.reset_settings()
    from app import web
    with pytest.raises(RuntimeError, match="Neon"):
        web.create_app()
    S.reset_settings()
