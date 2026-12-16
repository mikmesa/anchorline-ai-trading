"""Mutable pilot configuration, persisted in config_history and validated against immutable rules."""
from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from . import settings as S
from .db import ConfigHistory, audit


class PilotConfig(BaseModel):
    trading_paused: bool = False                 # pause everything except risk-reducing exits
    new_entries_enabled: bool = True             # stop opening new positions, keep closing
    max_position_pct: float = Field(5.0, gt=0, le=S.HARD_MAX_POSITION_PCT)
    cash_reserve_pct: float = Field(20.0, ge=S.HARD_MIN_CASH_RESERVE_PCT, lt=100)
    max_exposure_pct: float = Field(60.0, gt=0, le=S.HARD_MAX_EXPOSURE_PCT)
    max_open_positions: int = Field(10, ge=0, le=20)
    daily_loss_limit_pct: float = Field(2.0, gt=0, le=10)
    max_drawdown_pct: float = Field(5.0, gt=0, le=20)
    min_trade_score: float = Field(75.0, ge=50, le=100)
    min_source_credibility: float = Field(70.0, ge=50, le=100)
    min_confidence: float = Field(60.0, ge=0, le=100)
    max_holding_sessions: int = Field(2, ge=1, le=S.HARD_MAX_HOLDING_SESSIONS)
    stop_loss_pct: float = Field(2.0, gt=0, le=20)
    take_profit_pct: float = Field(4.0, gt=0, le=50)
    exit_buffer_minutes: int = Field(15, ge=5, le=120)    # close before session close on deadline day
    entry_cutoff_minutes: int = Field(60, ge=15, le=390)  # no new entries this close to the bell
    max_event_age_minutes: int = Field(240, ge=15, le=1440)
    max_quote_age_seconds: int = Field(120, ge=5, le=900)
    max_spread_pct: float = Field(0.6, gt=0, le=5)
    min_price: float = Field(5.0, ge=1)
    min_avg_dollar_volume: float = Field(20_000_000, ge=0)
    max_priced_in_move_pct: float = Field(8.0, gt=0, le=50)
    max_adverse_move_pct: float = Field(2.5, gt=0, le=50)
    limit_slippage_pct: float = Field(0.2, ge=0, le=2)
    entry_order_timeout_minutes: int = Field(5, ge=1, le=60)
    excluded_symbols: list[str] = Field(default_factory=list)
    allowed_sectors: list[str] = Field(default_factory=list)  # empty = all sectors
    allow_etfs: bool = False

    @field_validator("excluded_symbols")
    @classmethod
    def _upper(cls, v: list[str]) -> list[str]:
        return sorted({x.strip().upper() for x in v if x.strip()})

    @field_validator("take_profit_pct")
    @classmethod
    def _tp(cls, v: float) -> float:
        return v


DEFAULT = PilotConfig()

# Labels for the dashboard and emails.
LABELS = {
    "trading_paused": "Trading paused (exits continue)",
    "new_entries_enabled": "New entries enabled",
    "max_position_pct": "Max position size (% equity)",
    "cash_reserve_pct": "Minimum cash reserve (% equity)",
    "max_exposure_pct": "Max total exposure (% equity)",
    "max_open_positions": "Max open positions",
    "daily_loss_limit_pct": "Daily loss circuit breaker (%)",
    "max_drawdown_pct": "Max drawdown circuit breaker (%)",
    "min_trade_score": "Minimum trade score",
    "min_source_credibility": "Minimum source credibility",
    "min_confidence": "Minimum event confidence",
    "max_holding_sessions": "Max holding period (trading sessions)",
    "stop_loss_pct": "Stop-loss (%)",
    "take_profit_pct": "Take-profit (%)",
    "excluded_symbols": "Excluded symbols",
    "allowed_sectors": "Allowed sectors (empty = all)",
}


def load_config(s: Session) -> tuple[PilotConfig, int]:
    row = s.execute(select(ConfigHistory).order_by(ConfigHistory.version.desc()).limit(1)).scalar_one_or_none()
    if row is None:
        cfg = PilotConfig()
        s.add(ConfigHistory(version=1, config=cfg.model_dump(), changed_keys=[], changed_by="system",
                            reason="Initial pilot configuration"))
        s.flush()
        return cfg, 1
    return PilotConfig(**{**DEFAULT.model_dump(), **row.config}), row.version


def apply_changes(s: Session, changes: dict[str, Any], changed_by: str, reason: str) -> tuple[PilotConfig, dict]:
    """Validate and atomically persist. Raises ValueError on any violation (nothing is applied)."""
    cfg, version = load_config(s)
    data = cfg.model_dump()
    before = {k: data.get(k) for k in changes}
    for k in changes:
        if k not in data:
            raise ValueError(f"Unknown configuration key: {k}")
    data.update(changes)
    new_cfg = PilotConfig(**data)   # raises pydantic ValidationError → caller rejects
    if new_cfg.max_exposure_pct > 100 - new_cfg.cash_reserve_pct:
        raise ValueError(
            f"Max exposure {new_cfg.max_exposure_pct}% would conflict with the {new_cfg.cash_reserve_pct}% cash reserve")
    s.add(ConfigHistory(version=version + 1, config=new_cfg.model_dump(), changed_keys=list(changes),
                        changed_by=changed_by, reason=reason))
    audit(s, changed_by, "config_change", {"before": before, "after": changes, "reason": reason})
    s.flush()
    return new_cfg, before
