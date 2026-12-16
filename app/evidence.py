"""Evidence sufficiency and data-quality validation.

The research loop asks: "do we know enough to make THIS decision?" It never invents facts. A candidate
event is tradable only if every REQUIRED check passes. Missing evidence triggers bounded additional
research (more news for the ticker, the company's recent SEC filings, a link check). If the gaps remain
after the limit, the decision is NO TRADE and the missing items are recorded.

Pure functions here are shared by the live engine and the evaluation harness.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta

# Research limits (prevent unbounded loops / spend)
MAX_RESEARCH_ITERATIONS = 3
MAX_SOURCE_QUERIES = 4
RESEARCH_TIME_BUDGET_SECONDS = 20
URL_CHECK_TIMEOUT_SECONDS = 6

EVIDENCE_RUBRIC = [
    # (check id, required?, description)
    ("fields_complete", True, "Headline, publisher, original URL, publication timestamp and ticker are all present"),
    ("timestamp_valid", True, "Original publication timestamp is present, parseable and not in the future"),
    ("fresh", True, "Published within the maximum event age; never re-used as breaking news"),
    ("not_duplicate", True, "Not a syndicated/duplicate copy of an event already processed"),
    ("single_company", True, "Exactly one company is the subject (no ambiguous multi-ticker items)"),
    ("identity_confirmed", True, "Ticker resolves to an active listed security whose name matches the company in the text"),
    ("source_credible", True, "Source credibility ≥ minimum and source is not unverified"),
    ("direction_clear", True, "Classification gives a clear bullish/bearish direction"),
    ("no_contradiction", True, "No credible contradictory claim in the text, the LLM cross-check or other sources"),
    ("url_reachable", True, "Original URL is well-formed and not broken (404/410/DNS failure). 401/403/429 = exists but restricted"),
    ("market_data", True, "A current two-sided quote and liquidity data are available"),
    ("primary_confirmation", False, "Confirmed by a primary source (SEC filing or company release) — improves score, not required"),
]
REQUIRED = {c for c, req, _ in EVIDENCE_RUBRIC if req}

_GENERIC = {"inc", "inc.", "corp", "corp.", "corporation", "company", "co", "co.", "holdings", "group", "ltd", "plc",
            "the", "class", "a", "b", "common", "stock", "shares", "ordinary", "technologies", "international",
            "limited", "sa", "nv", "ag", "new", "american", "depositary", "adr", "&", "and", "of", "-"}


def name_tokens(name: str | None) -> list[str]:
    toks = [t.strip(".,()'").lower() for t in (name or "").split()]
    return [t for t in toks if t and t not in _GENERIC and len(t) >= 3]


def identity_check(ticker: str | None, asset: dict | None, text: str, company_name: str | None,
                   tickers_mentioned: list[str]) -> tuple[bool, str]:
    """Confirms the article is about THIS listed company, guarding against similar names."""
    if not ticker:
        return False, "No ticker"
    if asset is None:
        return False, f"{ticker} not found as a listed asset"
    if asset.get("status") != "active":
        return False, f"{ticker} is not active"
    asset_name = asset.get("name", "")
    toks = name_tokens(asset_name)
    low = f" {text.lower()} "
    exch_tag = re.search(r"\((?:nyse[a-z ]*|nasdaq[a-z]*|cboe bzx)\s*:\s*" + re.escape(ticker.lower()) + r"\)", low)
    if exch_tag:
        return True, f"Exchange tag '{ticker}' present in official release text"
    other_tags = {m.upper() for m in re.findall(r"\((?:nyse[a-z ]*|nasdaq[a-z]*|cboe bzx)\s*:\s*([a-z]{1,5}(?:\.[a-z])?)\)", low)}
    other_tags.discard(ticker.lower().upper())
    if other_tags:
        return False, (f"Text carries exchange tag(s) {sorted(other_tags)} but not {ticker}: article is about a different "
                       f"listed company (similar-name risk)")
    if company_name and toks and set(name_tokens(company_name)) & set(toks):
        return True, f"SEC/company name '{company_name}' matches listed name '{asset_name}'"
    if toks:
        primary = toks[0]
        if re.search(r"\b" + re.escape(primary) + r"\b", low):
            if ticker in tickers_mentioned or re.search(r"\b" + re.escape(ticker.lower()) + r"\b", low):
                return True, f"Listed name '{asset_name}' (token '{primary}') and ticker both referenced"
            return True, f"Listed name token '{primary}' found; ticker supplied by the feed's symbol tagging"
        return False, f"Text does not mention '{asset_name}' — possible wrong-company/similar-name mapping"
    return False, f"Listed name '{asset_name}' too generic to verify"


def url_check_status(url: str | None, http_status: int | None, error: str | None) -> tuple[bool, str]:
    if not url or not re.match(r"^https?://[^\s/]+\.[^\s/]+", url):
        return False, "Missing or malformed URL"
    if error:
        return False, f"Link check failed: {error}"
    if http_status is None:
        return True, "Link not checked (research budget) — URL well-formed"
    if http_status in (404, 410):
        return False, f"Broken link (HTTP {http_status})"
    if http_status in (401, 403, 429):
        return True, f"Link exists but publisher restricts automated access (HTTP {http_status})"
    if http_status >= 500:
        return True, f"Publisher server error (HTTP {http_status}); URL retained"
    return True, f"Link reachable (HTTP {http_status})"


@dataclass
class EvidenceInput:
    headline: str
    publisher: str
    url: str | None
    published_at: datetime | None
    now: datetime
    ticker: str | None
    tickers_mentioned: list[str]
    text: str
    company_name: str | None
    asset: dict | None
    source_type: str
    source_credibility: float
    min_source_credibility: float
    max_event_age_minutes: int
    duplicate_of: str | None
    sentiment: str
    counterarguments: list[str]
    contradicting_items: list[str]
    url_http_status: int | None = None
    url_error: str | None = None
    has_quote: bool = True
    has_liquidity: bool = True
    primary_confirmed: bool = False
    iterations: int = 1
    queries: list[str] = field(default_factory=list)


@dataclass
class EvidenceReport:
    sufficient: bool
    checks: list[dict]
    missing: list[str]
    quality_flags: list[str]
    iterations: int
    queries: list[str]

    def as_dict(self) -> dict:
        return {"sufficient": self.sufficient, "checks": self.checks, "missing": self.missing,
                "quality_flags": self.quality_flags, "iterations": self.iterations, "queries": self.queries,
                "limits": {"max_iterations": MAX_RESEARCH_ITERATIONS, "max_queries": MAX_SOURCE_QUERIES,
                           "time_budget_s": RESEARCH_TIME_BUDGET_SECONDS}}


def assess(e: EvidenceInput) -> EvidenceReport:
    checks: list[dict] = []
    flags: list[str] = []

    def add(cid: str, ok: bool, detail: str) -> None:
        checks.append({"check": cid, "ok": bool(ok), "required": cid in REQUIRED, "detail": detail})

    missing_fields = [n for n, v in (("headline", e.headline), ("publisher", e.publisher), ("url", e.url),
                                     ("published_at", e.published_at), ("ticker", e.ticker)) if not v]
    add("fields_complete", not missing_fields, "All key fields present" if not missing_fields
        else "Missing: " + ", ".join(missing_fields))
    if missing_fields:
        flags.append("missing_fields:" + ",".join(missing_fields))

    if e.published_at is None:
        add("timestamp_valid", False, "No original publication timestamp")
        add("fresh", False, "Cannot assess freshness without a publication timestamp")
    else:
        age = (e.now - e.published_at).total_seconds() / 60
        future = age < -5
        add("timestamp_valid", not future, "Timestamp valid" if not future else "Publication time is in the future")
        if future:
            flags.append("future_timestamp")
        add("fresh", 0 <= age <= e.max_event_age_minutes or (-5 <= age < 0),
            f"Published {age:.0f} min ago (max {e.max_event_age_minutes})")
        if age > e.max_event_age_minutes:
            flags.append("stale")

    add("not_duplicate", not e.duplicate_of, "Original item" if not e.duplicate_of
        else f"Duplicate of {e.duplicate_of}")
    single = bool(e.ticker) and len(set(e.tickers_mentioned or [e.ticker])) <= 1
    add("single_company", single, "One subject company" if single
        else f"Multiple or no tickers: {e.tickers_mentioned}")
    ok_id, why_id = identity_check(e.ticker, e.asset, f"{e.headline} {e.text}", e.company_name, e.tickers_mentioned)
    add("identity_confirmed", ok_id, why_id)
    if not ok_id:
        flags.append("identity_unconfirmed")
    cred_ok = e.source_type != "unverified" and e.source_credibility >= e.min_source_credibility
    add("source_credible", cred_ok, f"{e.publisher}: credibility {e.source_credibility:.0f} "
        f"(min {e.min_source_credibility:.0f}, type {e.source_type})")
    add("direction_clear", e.sentiment in ("bullish", "bearish"), f"Sentiment: {e.sentiment}")
    contra = [c for c in e.counterarguments if "Contradictory" in c or "disagreed" in c] + list(e.contradicting_items)
    add("no_contradiction", not contra, "No contradictory claims found" if not contra else "; ".join(contra)[:400])
    ok_url, why_url = url_check_status(e.url, e.url_http_status, e.url_error)
    add("url_reachable", ok_url, why_url)
    if not ok_url:
        flags.append("broken_or_missing_link")
    add("market_data", e.has_quote and e.has_liquidity, "Quote and liquidity available" if e.has_quote and e.has_liquidity
        else "Quote or liquidity data missing")
    add("primary_confirmation", e.primary_confirmed, "Primary source confirms" if e.primary_confirmed
        else "No primary-source confirmation (not required)")
    missing = [c["check"] for c in checks if c["required"] and not c["ok"]]
    return EvidenceReport(sufficient=not missing, checks=checks, missing=missing, quality_flags=flags,
                          iterations=e.iterations, queries=list(e.queries))


def researchable(missing: list[str]) -> list[str]:
    """Which gaps additional research could plausibly close."""
    return [m for m in missing if m in ("identity_confirmed", "url_reachable", "market_data")]
