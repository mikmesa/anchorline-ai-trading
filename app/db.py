"""Database models (SQLAlchemy 2.0). All timestamps are stored in UTC."""
from __future__ import annotations

import json
import os
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

from sqlalchemy import (JSON, Boolean, DateTime, Float, ForeignKey, Integer, String, Text, UniqueConstraint,
                        create_engine, event, select)
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from .settings import get_settings


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def new_id() -> str:
    return uuid.uuid4().hex[:16]


class UTCDateTime(DateTime):
    cache_ok = True


class Base(DeclarativeBase):
    type_annotation_map = {datetime: DateTime(timezone=True), dict: JSON, list: JSON}


def _ts() -> Mapped[datetime]:
    return mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class NewsSource(Base):
    __tablename__ = "news_sources"
    id: Mapped[str] = mapped_column(String(64), primary_key=True)   # canonical publisher key
    name: Mapped[str] = mapped_column(String(200))
    source_type: Mapped[str] = mapped_column(String(40))            # regulatory|official|newswire|macro|unverified
    initial_credibility: Mapped[float] = mapped_column(Float)
    current_credibility: Mapped[float] = mapped_column(Float)
    events_assessed: Mapped[int] = mapped_column(Integer, default=0)
    correct_interpretations: Mapped[int] = mapped_column(Integer, default=0)
    incorrect_interpretations: Mapped[int] = mapped_column(Integer, default=0)
    neutral_outcomes: Mapped[int] = mapped_column(Integer, default=0)
    sum_trade_return_pct: Mapped[float] = mapped_column(Float, default=0.0)
    trades_evaluated: Mapped[int] = mapped_column(Integer, default=0)
    last_updated: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = _ts()


class CredibilityHistory(Base):
    __tablename__ = "credibility_history"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    source_id: Mapped[str] = mapped_column(ForeignKey("news_sources.id"), index=True)
    trade_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    previous: Mapped[float] = mapped_column(Float)
    new: Mapped[float] = mapped_column(Float)
    reason: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = _ts()


class SourcePoll(Base):
    __tablename__ = "source_polls"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    feed: Mapped[str] = mapped_column(String(80), index=True)
    status: Mapped[str] = mapped_column(String(20))   # ok|error|skipped
    items: Mapped[int] = mapped_column(Integer, default=0)
    new_items: Mapped[int] = mapped_column(Integer, default=0)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = _ts()


class NewsEvent(Base):
    __tablename__ = "news_events"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    external_id: Mapped[str] = mapped_column(String(300), unique=True)
    dedupe_key: Mapped[str] = mapped_column(String(300), index=True)
    duplicate_of: Mapped[str | None] = mapped_column(String(32), nullable=True, index=True)
    feed: Mapped[str] = mapped_column(String(80))
    source_id: Mapped[str] = mapped_column(String(64), index=True)
    publisher: Mapped[str] = mapped_column(String(200))
    headline: Mapped[str] = mapped_column(Text)
    summary: Mapped[str] = mapped_column(Text, default="")
    url: Mapped[str] = mapped_column(Text)
    published_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    first_seen_at: Mapped[datetime] = _ts()
    retrieved_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    company_name: Mapped[str | None] = mapped_column(String(300), nullable=True)
    ticker: Mapped[str | None] = mapped_column(String(16), nullable=True, index=True)
    exchange: Mapped[str | None] = mapped_column(String(20), nullable=True)
    tickers_mentioned: Mapped[list] = mapped_column(JSON, default=list)
    category: Mapped[str] = mapped_column(String(60), default="unclassified")
    description: Mapped[str] = mapped_column(Text, default="")
    sentiment: Mapped[str] = mapped_column(String(10), default="neutral")
    impact: Mapped[str] = mapped_column(Text, default="")
    confidence: Mapped[float] = mapped_column(Float, default=0)
    source_credibility: Mapped[float] = mapped_column(Float, default=0)
    evidence: Mapped[list] = mapped_column(JSON, default=list)
    counterarguments: Mapped[list] = mapped_column(JSON, default=list)
    priced_in: Mapped[str] = mapped_column(String(200), default="not assessed")
    actionable: Mapped[bool] = mapped_column(Boolean, default=False)
    rejection_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    analysis_method: Mapped[str] = mapped_column(String(80), default="")
    score: Mapped[float | None] = mapped_column(Float, nullable=True)
    score_breakdown: Mapped[dict] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(20), default="new", index=True)  # new|analysed|evaluated|traded|rejected
    trade_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    evidence_report: Mapped[dict] = mapped_column(JSON, default=dict, nullable=True)
    quality_flags: Mapped[list] = mapped_column(JSON, default=list, nullable=True)


class TradeProposal(Base):
    __tablename__ = "trade_proposals"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    event_id: Mapped[str] = mapped_column(ForeignKey("news_events.id"), index=True)
    symbol: Mapped[str] = mapped_column(String(16))
    side: Mapped[str] = mapped_column(String(8), default="buy")
    score: Mapped[float] = mapped_column(Float)
    qty: Mapped[int] = mapped_column(Integer, default=0)
    limit_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    notional: Mapped[float] = mapped_column(Float, default=0)
    decision: Mapped[str] = mapped_column(String(20))   # approved|rejected
    risk_checks: Mapped[list] = mapped_column(JSON, default=list)
    rejection_reasons: Mapped[list] = mapped_column(JSON, default=list)
    reasoning: Mapped[str] = mapped_column(Text, default="")
    config_snapshot: Mapped[dict] = mapped_column(JSON, default=dict)
    trade_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    created_at: Mapped[datetime] = _ts()


class Trade(Base):
    """One round trip: entry fill(s) → complete exit. Alpaca fills are the source of truth."""
    __tablename__ = "trades"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    symbol: Mapped[str] = mapped_column(String(16), index=True)
    event_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    proposal_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    status: Mapped[str] = mapped_column(String(20), index=True)  # pending_entry|open|exit_pending|closed|cancelled
    source_ids: Mapped[list] = mapped_column(JSON, default=list)
    source_credibility_at_entry: Mapped[float | None] = mapped_column(Float, nullable=True)
    event_category: Mapped[str | None] = mapped_column(String(60), nullable=True)
    confidence_at_entry: Mapped[float | None] = mapped_column(Float, nullable=True)
    score_at_entry: Mapped[float | None] = mapped_column(Float, nullable=True)
    reasoning: Mapped[str] = mapped_column(Text, default="")
    requested_qty: Mapped[int] = mapped_column(Integer, default=0)
    entry_qty: Mapped[float] = mapped_column(Float, default=0)
    entry_avg_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    entry_filled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    entry_session: Mapped[str | None] = mapped_column(String(10), nullable=True)
    latest_exit_session: Mapped[str | None] = mapped_column(String(10), nullable=True)
    exit_deadline: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    exit_policy: Mapped[dict] = mapped_column(JSON, default=dict)
    exit_qty: Mapped[float] = mapped_column(Float, default=0)
    exit_avg_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    exit_filled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    exit_reason: Mapped[str | None] = mapped_column(String(80), nullable=True)
    realized_pnl: Mapped[float | None] = mapped_column(Float, nullable=True)
    return_pct: Mapped[float | None] = mapped_column(Float, nullable=True)
    benchmark_entry: Mapped[float | None] = mapped_column(Float, nullable=True)
    benchmark_exit: Mapped[float | None] = mapped_column(Float, nullable=True)
    excess_return_pct: Mapped[float | None] = mapped_column(Float, nullable=True)
    interpretation_correct: Mapped[str | None] = mapped_column(String(12), nullable=True)
    learning_applied: Mapped[bool] = mapped_column(Boolean, default=False)
    is_external: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = _ts()
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class Order(Base):
    __tablename__ = "orders"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    client_order_id: Mapped[str] = mapped_column(String(64), unique=True)
    alpaca_order_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    trade_id: Mapped[str] = mapped_column(ForeignKey("trades.id"), index=True)
    purpose: Mapped[str] = mapped_column(String(10))  # entry|exit
    symbol: Mapped[str] = mapped_column(String(16))
    side: Mapped[str] = mapped_column(String(8))
    order_type: Mapped[str] = mapped_column(String(12))
    qty: Mapped[float] = mapped_column(Float)
    limit_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    status: Mapped[str] = mapped_column(String(24), default="submitting", index=True)
    filled_qty: Mapped[float] = mapped_column(Float, default=0)
    filled_avg_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    submitted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    filled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    raw: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = _ts()
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class Fill(Base):
    __tablename__ = "fills"
    id: Mapped[str] = mapped_column(String(80), primary_key=True)   # Alpaca activity id
    alpaca_order_id: Mapped[str] = mapped_column(String(64), index=True)
    order_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    trade_id: Mapped[str | None] = mapped_column(String(32), nullable=True, index=True)
    symbol: Mapped[str] = mapped_column(String(16))
    side: Mapped[str] = mapped_column(String(8))
    qty: Mapped[float] = mapped_column(Float)
    price: Mapped[float] = mapped_column(Float)
    transaction_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = _ts()


class PortfolioSnapshot(Base):
    __tablename__ = "portfolio_snapshots"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    equity: Mapped[float] = mapped_column(Float)
    cash: Mapped[float] = mapped_column(Float)
    long_market_value: Mapped[float] = mapped_column(Float)
    buying_power: Mapped[float] = mapped_column(Float)
    last_equity: Mapped[float | None] = mapped_column(Float, nullable=True)
    positions: Mapped[list] = mapped_column(JSON, default=list)
    created_at: Mapped[datetime] = _ts()


class EmailReport(Base):
    __tablename__ = "email_reports"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    report_key: Mapped[str] = mapped_column(String(40), unique=True)  # daily:YYYY-MM-DD | final
    report_type: Mapped[str] = mapped_column(String(12))
    subject: Mapped[str] = mapped_column(Text)
    body_text: Mapped[str] = mapped_column(Text)
    body_html: Mapped[str] = mapped_column(Text, default="")
    recipient: Mapped[str] = mapped_column(String(200))
    status: Mapped[str] = mapped_column(String(20))   # generated|sent|failed|not_configured
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    provider_response: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_catch_up: Mapped[bool] = mapped_column(Boolean, default=False)
    scheduled_for: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = _ts()


class IncomingEmail(Base):
    __tablename__ = "incoming_emails"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    message_id: Mapped[str] = mapped_column(String(300), unique=True)
    imap_uid: Mapped[str | None] = mapped_column(String(40), nullable=True)
    sender: Mapped[str] = mapped_column(String(300))
    subject: Mapped[str] = mapped_column(Text, default="")
    received_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    body_excerpt: Mapped[str] = mapped_column(Text, default="")
    authorised: Mapped[bool] = mapped_column(Boolean, default=False)
    auth_detail: Mapped[str] = mapped_column(Text, default="")
    classification: Mapped[str] = mapped_column(String(30))  # command|ordinary|unauthorised|malicious|ambiguous|malformed
    decision: Mapped[str] = mapped_column(String(30))
    decision_detail: Mapped[str] = mapped_column(Text, default="")
    reply_status: Mapped[str | None] = mapped_column(String(40), nullable=True)
    created_at: Mapped[datetime] = _ts()


class EmailInstruction(Base):
    __tablename__ = "email_instructions"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    incoming_email_id: Mapped[str] = mapped_column(ForeignKey("incoming_emails.id"), index=True)
    instruction_text: Mapped[str] = mapped_column(Text)
    parsed_key: Mapped[str | None] = mapped_column(String(60), nullable=True)
    parsed_value: Mapped[str | None] = mapped_column(Text, nullable=True)
    previous_value: Mapped[str | None] = mapped_column(Text, nullable=True)
    new_value: Mapped[str | None] = mapped_column(Text, nullable=True)
    decision: Mapped[str] = mapped_column(String(20))   # applied|rejected|ambiguous
    reason: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = _ts()


class ConfigHistory(Base):
    __tablename__ = "config_history"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    version: Mapped[int] = mapped_column(Integer, index=True)
    config: Mapped[dict] = mapped_column(JSON)
    changed_keys: Mapped[list] = mapped_column(JSON, default=list)
    changed_by: Mapped[str] = mapped_column(String(200))
    reason: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = _ts()


class CostEntry(Base):
    __tablename__ = "cost_entries"
    __table_args__ = (UniqueConstraint("cost_date", "item", name="uq_cost_day_item"),)
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    cost_date: Mapped[str] = mapped_column(String(10), index=True)   # IST date
    item: Mapped[str] = mapped_column(String(80))
    category: Mapped[str] = mapped_column(String(40))
    basis: Mapped[str] = mapped_column(String(30))     # actual_metered|estimated|fixed_allocated|unknown
    amount_usd: Mapped[float | None] = mapped_column(Float, nullable=True)
    quantity: Mapped[float] = mapped_column(Float, default=0)
    unit: Mapped[str] = mapped_column(String(30), default="")
    note: Mapped[str] = mapped_column(Text, default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class HealthEvent(Base):
    __tablename__ = "health_events"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    component: Mapped[str] = mapped_column(String(60), index=True)
    status: Mapped[str] = mapped_column(String(12))   # ok|degraded|error|info
    message: Mapped[str] = mapped_column(Text)
    detail: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = _ts()


class SchedulerExecution(Base):
    __tablename__ = "scheduler_executions"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    job: Mapped[str] = mapped_column(String(60), index=True)
    status: Mapped[str] = mapped_column(String(12))    # running|ok|error|skipped
    started_at: Mapped[datetime] = _ts()
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    detail: Mapped[str] = mapped_column(Text, default="")


class JobLock(Base):
    __tablename__ = "job_locks"
    name: Mapped[str] = mapped_column(String(60), primary_key=True)
    holder: Mapped[str] = mapped_column(String(60))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class KV(Base):
    """Small persistent key/value state (last-success timestamps, flags)."""
    __tablename__ = "kv"
    key: Mapped[str] = mapped_column(String(80), primary_key=True)
    value: Mapped[str] = mapped_column(Text)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class AuditLog(Base):
    __tablename__ = "audit_log"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    actor: Mapped[str] = mapped_column(String(80))
    action: Mapped[str] = mapped_column(String(80), index=True)
    status: Mapped[str] = mapped_column(String(20), default="ok")
    entity_type: Mapped[str | None] = mapped_column(String(40), nullable=True)
    entity_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    detail: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = _ts()


class Escalation(Base):
    """Raised when the system cannot safely act: insufficient evidence, rule conflict, failed exit, etc.
    Escalations never block autonomous operation; they make problems visible to the committee."""
    __tablename__ = "escalations"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    kind: Mapped[str] = mapped_column(String(50), index=True)
    severity: Mapped[str] = mapped_column(String(12))      # critical|high|medium|low
    message: Mapped[str] = mapped_column(Text)
    entity_type: Mapped[str | None] = mapped_column(String(40), nullable=True)
    entity_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(String(12), default="open")   # open|resolved
    resolution: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = _ts()
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class KillEvent(Base):
    __tablename__ = "kill_events"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    criterion: Mapped[str] = mapped_column(String(50), index=True)
    level: Mapped[str] = mapped_column(String(12))          # warning|pause_entries|shutdown
    state: Mapped[str] = mapped_column(String(12))          # triggered|cleared
    detail: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = _ts()


class LearningRecord(Base):
    """ACT → SIGNAL → CAPTURE → STORE for one completed trade; RETRIEVE/APPLY read these."""
    __tablename__ = "learning_records"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    trade_id: Mapped[str] = mapped_column(String(32), unique=True)
    event_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    symbol: Mapped[str] = mapped_column(String(16))
    source_ids: Mapped[list] = mapped_column(JSON, default=list)
    category: Mapped[str | None] = mapped_column(String(60), nullable=True, index=True)
    tags: Mapped[list] = mapped_column(JSON, default=list)
    act: Mapped[dict] = mapped_column(JSON, default=dict)          # decision + action taken
    expected: Mapped[dict] = mapped_column(JSON, default=dict)     # expected direction/magnitude
    actual: Mapped[dict] = mapped_column(JSON, default=dict)       # realised return, benchmark, holding
    signal: Mapped[str] = mapped_column(String(30))                # meaningful difference, or none
    source_factual_accuracy: Mapped[str] = mapped_column(String(20))   # not_disputed|contradicted|unknown
    classification_accuracy: Mapped[str] = mapped_column(String(20))   # confirmed_by_primary|unconfirmed
    directional_accuracy: Mapped[str] = mapped_column(String(12))      # correct|incorrect|neutral
    trade_performance: Mapped[str] = mapped_column(String(12))         # win|loss|flat
    market_condition: Mapped[str] = mapped_column(String(20))          # up|down|flat (SPY)
    lesson: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = _ts()


class EvalRun(Base):
    __tablename__ = "eval_runs"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    suite_version: Mapped[str] = mapped_column(String(20))
    trigger: Mapped[str] = mapped_column(String(30))
    total: Mapped[int] = mapped_column(Integer, default=0)
    passed: Mapped[int] = mapped_column(Integer, default=0)
    failed: Mapped[int] = mapped_column(Integer, default=0)
    critical_failed: Mapped[int] = mapped_column(Integer, default=0)
    deterministic: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = _ts()


class EvalResult(Base):
    __tablename__ = "eval_results"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    run_id: Mapped[str] = mapped_column(ForeignKey("eval_runs.id"), index=True)
    test_id: Mapped[str] = mapped_column(String(40), index=True)
    condition: Mapped[str] = mapped_column(String(60))
    case_type: Mapped[str] = mapped_column(String(30))
    error_type_guarded: Mapped[str] = mapped_column(String(20))   # false_positive|false_negative|both
    severity: Mapped[str] = mapped_column(String(12))
    input: Mapped[dict] = mapped_column(JSON, default=dict)
    expected: Mapped[str] = mapped_column(Text)
    actual: Mapped[str] = mapped_column(Text)
    intermediate: Mapped[dict] = mapped_column(JSON, default=dict)
    assertion: Mapped[str] = mapped_column(Text)
    passed: Mapped[bool] = mapped_column(Boolean)
    explanation: Mapped[str] = mapped_column(Text, default="")


class BackupRecord(Base):
    __tablename__ = "backup_records"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    path: Mapped[str] = mapped_column(Text)
    size_bytes: Mapped[int] = mapped_column(Integer, default=0)
    status: Mapped[str] = mapped_column(String(20))        # created|verified|failed
    restore_test: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = _ts()


class DailyReview(Base):
    __tablename__ = "daily_reviews"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    review_date: Mapped[str] = mapped_column(String(10), unique=True)
    operational: Mapped[dict] = mapped_column(JSON, default=dict)
    financial: Mapped[dict] = mapped_column(JSON, default=dict)
    findings: Mapped[list] = mapped_column(JSON, default=list)
    created_at: Mapped[datetime] = _ts()


class ExplanationFeedback(Base):
    __tablename__ = "explanation_feedback"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=new_id)
    trade_id: Mapped[str] = mapped_column(String(32), index=True)
    role: Mapped[str] = mapped_column(String(20))
    understood: Mapped[bool] = mapped_column(Boolean)
    verified_source: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = _ts()


# ---------------------------------------------------------------------------
_engine = None
_Session: sessionmaker | None = None


def init_db(url: str | None = None):
    global _engine, _Session
    url = url or get_settings().database_url
    if url.startswith("sqlite:///"):
        path = url.replace("sqlite:///", "", 1)
        if path and path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    if url.startswith("postgres://"):
        url = url.replace("postgres://", "postgresql://", 1)
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+psycopg://", 1)   # psycopg 3 driver (Neon/managed Postgres)
    kwargs: dict[str, Any] = {"future": True, "pool_pre_ping": True}
    if url.startswith("sqlite"):
        kwargs["connect_args"] = {"check_same_thread": False, "timeout": 30}
    elif url.startswith("postgresql+psycopg"):
        # Neon's pooled endpoint (PgBouncer, transaction mode): no server-side prepared statements, short pool.
        kwargs["connect_args"] = {"prepare_threshold": None, "connect_timeout": 10}
        kwargs.update(pool_size=2, max_overflow=2, pool_recycle=300)
    _engine = create_engine(url, **kwargs)
    if url.startswith("sqlite"):
        @event.listens_for(_engine, "connect")
        def _pragma(dbapi_conn, _):  # noqa: ANN001
            cur = dbapi_conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL")
            cur.execute("PRAGMA busy_timeout=30000")
            cur.close()
    Base.metadata.create_all(_engine)   # idempotent schema initialisation; never drops data
    migrate(_engine)
    _Session = sessionmaker(bind=_engine, expire_on_commit=False, future=True)
    return _engine


from sqlalchemy.ext.compiler import compiles as _compiles
from sqlalchemy.types import VARCHAR as _VARCHAR


@_compiles(_VARCHAR, "postgresql")
def _pg_unbounded_varchar(type_, compiler, **kw):
    """String(n) lengths are documentation here (SQLite never enforced them). On Postgres they would turn a
    long label into a failed transaction, so text columns are unbounded there too."""
    return "VARCHAR"


def migrate(engine) -> list[str]:
    """Additive migrations: add any model column missing from an existing table. Never drops or rewrites data.
    On Postgres also widens any bounded VARCHAR column created earlier (lossless)."""
    from sqlalchemy import inspect, text
    added = []
    if engine.dialect.name == "postgresql":
        with engine.begin() as conn:
            rows = conn.execute(text(
                "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = current_schema() "
                "AND data_type = 'character varying' AND character_maximum_length IS NOT NULL")).all()
            for t, c in rows:
                conn.execute(text(f'ALTER TABLE "{t}" ALTER COLUMN "{c}" TYPE VARCHAR'))
                added.append(f"{t}.{c} widened")
    insp = inspect(engine)
    for table in Base.metadata.sorted_tables:
        if not insp.has_table(table.name):
            continue
        existing = {c["name"] for c in insp.get_columns(table.name)}
        for col in table.columns:
            if col.name not in existing:
                ddl = f'ALTER TABLE {table.name} ADD COLUMN {col.name} {col.type.compile(engine.dialect)}'
                with engine.begin() as conn:
                    conn.execute(text(ddl))
                added.append(f"{table.name}.{col.name}")
    return added


@contextmanager
def session_scope() -> Iterator[Session]:
    if _Session is None:
        init_db()
    s = _Session()
    try:
        yield s
        s.commit()
    except Exception:
        s.rollback()
        raise
    finally:
        s.close()


def kv_get(s: Session, key: str, default: Any = None) -> Any:
    row = s.get(KV, key)
    if row is None:
        return default
    try:
        return json.loads(row.value)
    except Exception:
        return row.value


def kv_set(s: Session, key: str, value: Any) -> None:
    row = s.get(KV, key)
    payload = json.dumps(value, default=str)
    if row is None:
        s.add(KV(key=key, value=payload))
    else:
        row.value = payload
        row.updated_at = utcnow()


def audit(s: Session, actor: str, action: str, detail: dict | None = None, status: str = "ok",
          entity_type: str | None = None, entity_id: str | None = None) -> None:
    s.add(AuditLog(actor=actor, action=action, status=status, entity_type=entity_type,
                   entity_id=entity_id, detail=detail or {}))


def health(s: Session, component: str, status: str, message: str, detail: dict | None = None) -> None:
    s.add(HealthEvent(component=component, status=status, message=message[:2000], detail=detail or {}))


def mark_success(s: Session, component: str) -> None:
    kv_set(s, f"last_success:{component}", utcnow().isoformat())


def as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_ts(value: str | None) -> datetime | None:
    """Parse Alpaca/RFC3339 timestamps, including nanosecond precision."""
    if not value:
        return None
    import re as _re
    v = str(value).strip().replace("Z", "+00:00")
    v = _re.sub(r"(\.\d{6})\d+", r"\1", v)
    try:
        dt = datetime.fromisoformat(v)
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
