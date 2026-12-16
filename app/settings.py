"""Environment settings and immutable pilot rules.

Secrets are read from the environment only. Nothing in this module ever logs,
returns or persists a secret value.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date

# ---------------------------------------------------------------------------
# IMMUTABLE PILOT RULES — cannot be changed by email, dashboard or LLM output.
# ---------------------------------------------------------------------------
APPROVED_TRADING_URL = "https://paper-api.alpaca.markets"
APPROVED_DATA_URL = "https://data.alpaca.markets"
HARD_MAX_POSITION_PCT = 10.0          # % of current equity per ticker
HARD_MIN_CASH_RESERVE_PCT = 20.0      # % of equity that must stay in cash
HARD_MAX_EXPOSURE_PCT = 80.0          # implied by the cash reserve
HARD_MAX_HOLDING_SESSIONS = 3         # entry session counts as day one
PILOT_START = date(2026, 12, 14)
PILOT_END = date(2026, 12, 18)
STARTING_CAPITAL = 100_000.0
TARGET_COMPLETED_TRADES = 20
FAMILY_COUNT = 14


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


@dataclass(frozen=True)
class Settings:
    apca_key_id: str = field(default_factory=lambda: _env("APCA_API_KEY_ID"), repr=False)
    apca_secret: str = field(default_factory=lambda: _env("APCA_API_SECRET_KEY"), repr=False)
    apca_base_url: str = field(default_factory=lambda: _env("APCA_API_BASE_URL", APPROVED_TRADING_URL))
    apca_data_feed: str = field(default_factory=lambda: _env("APCA_DATA_FEED", "iex"))

    # Neon's Vercel integration provides DATABASE_URL (older integrations: POSTGRES_URL).
    database_url: str = field(default_factory=lambda: _env("DATABASE_URL") or _env("POSTGRES_URL")
                              or "sqlite:///./data/anchorline.db")
    session_secret: str = field(default_factory=lambda: _env("SESSION_SECRET"), repr=False)

    admin_username: str = field(default_factory=lambda: _env("ADMIN_USERNAME"))
    admin_password: str = field(default_factory=lambda: _env("ADMIN_PASSWORD"), repr=False)
    family_username: str = field(default_factory=lambda: _env("FAMILY_USERNAME"))
    family_password: str = field(default_factory=lambda: _env("FAMILY_PASSWORD"), repr=False)
    owner_username: str = field(default_factory=lambda: _env("OWNER_USERNAME"))
    owner_password: str = field(default_factory=lambda: _env("OWNER_PASSWORD"), repr=False)
    family_label: str = field(default_factory=lambda: _env("FAMILY_LABEL", "Family 1 of 14"))
    family_share_pct: float = field(default_factory=lambda: float(_env("FAMILY_SHARE_PCT", str(100 / FAMILY_COUNT))))
    family_allocation_method: str = field(default_factory=lambda: _env(
        "FAMILY_ALLOCATION_METHOD", "Equal-share demonstration assumption (1/14). Not the legal or beneficial ownership structure."))

    email_sender: str = field(default_factory=lambda: _env("EMAIL_SENDER"))
    email_recipient: str = field(default_factory=lambda: _env("EMAIL_RECIPIENT", "squad_1@pg27.mesaschool.co"))
    authorised_command_sender: str = field(default_factory=lambda: _env("AUTHORISED_COMMAND_SENDER", "squad_1@pg27.mesaschool.co"))
    smtp_host: str = field(default_factory=lambda: _env("SMTP_HOST"))
    smtp_port: int = field(default_factory=lambda: int(_env("SMTP_PORT", "587") or 587))
    smtp_username: str = field(default_factory=lambda: _env("SMTP_USERNAME"))
    smtp_password: str = field(default_factory=lambda: _env("SMTP_PASSWORD"), repr=False)
    resend_api_key: str = field(default_factory=lambda: _env("RESEND_API_KEY"), repr=False)
    imap_host: str = field(default_factory=lambda: _env("IMAP_HOST"))
    imap_port: int = field(default_factory=lambda: int(_env("IMAP_PORT", "993") or 993))
    imap_username: str = field(default_factory=lambda: _env("IMAP_USERNAME"))
    imap_password: str = field(default_factory=lambda: _env("IMAP_PASSWORD"), repr=False)

    anthropic_api_key: str = field(default_factory=lambda: _env("ANTHROPIC_API_KEY"), repr=False)
    llm_model: str = field(default_factory=lambda: _env("LLM_MODEL", "claude-haiku-5-5"))
    llm_input_usd_per_mtok: float = field(default_factory=lambda: float(_env("LLM_INPUT_USD_PER_MTOK", "1.0")))
    llm_daily_budget_usd: float = field(default_factory=lambda: float(_env("LLM_DAILY_BUDGET_USD", "2.0")))
    llm_output_usd_per_mtok: float = field(default_factory=lambda: float(_env("LLM_OUTPUT_USD_PER_MTOK", "5.0")))

    sec_user_agent: str = field(default_factory=lambda: _env("SEC_USER_AGENT", "Anchorline Capital paper-trading research"))

    hosting_monthly_usd: float = field(default_factory=lambda: float(_env("HOSTING_MONTHLY_USD", "7.0")))
    disk_monthly_usd: float = field(default_factory=lambda: float(_env("DISK_MONTHLY_USD", "0.25")))
    email_monthly_usd: float = field(default_factory=lambda: float(_env("EMAIL_MONTHLY_USD", "0")))

    scheduler_enabled: bool = field(default_factory=lambda: _env("SCHEDULER_ENABLED", "true").lower() == "true")
    public_url: str = field(default_factory=lambda: _env("PUBLIC_URL"))
    # Read-only, redacted assessment view without login (course requirement). Privileged operations stay protected.
    public_assessment: bool = field(default_factory=lambda: _env("PUBLIC_ASSESSMENT", "true").lower() == "true")
    cron_secret: str = field(default_factory=lambda: _env("CRON_SECRET"), repr=False)
    # Serverless hosts (Vercel sets VERCEL=1) cannot keep a background scheduler alive; jobs run on /api/cron/tick.
    serverless: bool = field(default_factory=lambda: _env("VERCEL") == "1" or _env("SERVERLESS").lower() == "true")
    # External pingers (cron-job.org) wait ~30 s; new jobs start only within this budget, later ones defer.
    tick_budget_seconds: float = field(default_factory=lambda: float(_env("TICK_BUDGET_SECONDS", "12")))

    @property
    def llm_enabled(self) -> bool:
        return bool(self.anthropic_api_key)

    @property
    def smtp_configured(self) -> bool:
        return bool(self.resend_api_key and self.email_sender) or bool(
            self.smtp_host and self.smtp_username and self.smtp_password and self.email_sender)

    @property
    def imap_configured(self) -> bool:
        return bool(self.imap_host and self.imap_username and self.imap_password)

    def missing_inputs(self) -> list[str]:
        missing = []
        if not (self.apca_key_id and self.apca_secret):
            missing.append("APCA_API_KEY_ID / APCA_API_SECRET_KEY (Alpaca PAPER keys)")
        if not self.smtp_configured:
            missing.append("EMAIL_SENDER + SMTP_HOST/SMTP_USERNAME/SMTP_PASSWORD (or RESEND_API_KEY)")
        if not self.imap_configured:
            missing.append("IMAP_HOST / IMAP_USERNAME / IMAP_PASSWORD (inbox that receives Karthik's instructions)")
        for role in ("admin", "family", "owner"):
            if not (getattr(self, f"{role}_username") and getattr(self, f"{role}_password")):
                missing.append(f"{role.upper()}_USERNAME / {role.upper()}_PASSWORD")
        if not self.session_secret:
            missing.append("SESSION_SECRET")
        return missing


_settings: Settings | None = None


def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings


def reset_settings() -> None:
    global _settings
    _settings = None
