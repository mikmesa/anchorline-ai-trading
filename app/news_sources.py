"""News discovery: SEC EDGAR, Alpaca (Benzinga) news, official company press-release wires, Fed and BLS.

Each fetcher returns normalised raw items. A failing feed is logged as an error in source_polls and
never represented as successful; the remaining feeds continue.
"""
from __future__ import annotations

import hashlib
import html
import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Callable

import feedparser
import httpx

from .settings import Settings

log = logging.getLogger("anchorline.news")

# Initial credibility framework — engineering assumptions, not measured reliability.
SOURCE_REGISTRY: dict[str, tuple[str, str, float]] = {
    "sec_edgar": ("SEC EDGAR filing", "regulatory", 100.0),
    "federal_reserve": ("Federal Reserve Board", "macro", 100.0),
    "bls": ("US Bureau of Labor Statistics", "macro", 100.0),
    "globenewswire": ("GlobeNewswire (official company release)", "official", 92.0),
    "prnewswire": ("PR Newswire (official company release)", "official", 92.0),
    "businesswire": ("Business Wire (official company release)", "official", 92.0),
    "benzinga": ("Benzinga via Alpaca News", "newswire", 82.0),
    "unverified": ("Unverified publisher", "unverified", 40.0),
}

EXCHANGE_RE = re.compile(
    r"\((?:NYSE American|NYSE Arca|NYSE|NASDAQ|Nasdaq|NasdaqGS|NasdaqGM|NasdaqCM|Cboe BZX)\s*:\s*([A-Z]{1,5}(?:\.[A-Z])?)\)")
EXCHANGE_NAME_RE = re.compile(r"\((NYSE American|NYSE Arca|NYSE|NASDAQ|Nasdaq\w*|Cboe BZX)\s*:")

_TAG_RE = re.compile(r"<[^>]+>")


def strip_html(s: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(_TAG_RE.sub(" ", s or ""))).strip()


def _parse_dt(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, time.struct_time):
        return datetime(*value[:6], tzinfo=timezone.utc)
    v = str(value).strip()
    try:
        return datetime.fromisoformat(v.replace("Z", "+00:00")).astimezone(timezone.utc)
    except ValueError:
        pass
    try:
        return parsedate_to_datetime(v).astimezone(timezone.utc)
    except Exception:  # noqa: BLE001
        return None


def raw_item(**kw: Any) -> dict:
    kw.setdefault("summary", "")
    kw.setdefault("tickers", [])
    kw.setdefault("company_name", None)
    kw.setdefault("exchange", None)
    return kw


class FeedError(RuntimeError):
    pass


class NewsFetcher:
    def __init__(self, settings: Settings, broker=None, http: httpx.Client | None = None):
        self.settings = settings
        self.broker = broker
        self.http = http or httpx.Client(timeout=20, follow_redirects=True,
                                         headers={"User-Agent": settings.sec_user_agent})
        self._cik_map: dict[str, tuple[str, str]] | None = None

    # ---- feeds -------------------------------------------------------------
    def feeds(self) -> dict[str, Callable[[], list[dict]]]:
        return {
            "alpaca_news": self.alpaca_news,
            "sec_8k": self.sec_current_8k,
            "globenewswire": lambda: self.wire_rss("globenewswire",
                "https://www.globenewswire.com/RssFeed/orgclass/1/feedTitle/GlobeNewswire%20-%20News%20about%20Public%20Companies"),
            "prnewswire": lambda: self.wire_rss("prnewswire", "https://www.prnewswire.com/rss/news-releases-list.rss"),
            "businesswire": lambda: self.wire_rss("businesswire",
                "https://feed.businesswire.com/rss/home/?rss=G1QFDERJXkJeEFpRWQ=="),
            "federal_reserve": lambda: self.macro_rss("federal_reserve", "https://www.federalreserve.gov/feeds/press_all.xml"),
            "bls": lambda: self.macro_rss("bls", "https://www.bls.gov/feed/bls_latest.rss"),
        }

    def alpaca_news(self) -> list[dict]:
        if self.broker is None:
            raise FeedError("Alpaca broker not available (credentials missing or safety check failed)")
        after = datetime.now(timezone.utc) - timedelta(hours=18)
        return self.alpaca_items(self.broker.get_news(after=after, limit=50))

    @staticmethod
    def alpaca_items(items: list[dict]) -> list[dict]:
        out = []
        for n in items:
            src = (n.get("source") or "unverified").lower()
            source_id = src if src in SOURCE_REGISTRY else "unverified"
            out.append(raw_item(
                external_id=f"alpaca:{n.get('id')}", feed="alpaca_news", source_id=source_id,
                publisher=f"{src.title()} (Alpaca News API)", headline=strip_html(n.get("headline", "")),
                summary=strip_html(n.get("summary", ""))[:1500], url=n.get("url") or "",
                published_at=_parse_dt(n.get("created_at")), tickers=[s.upper() for s in n.get("symbols") or []],
                author=n.get("author")))
        return out

    def _get(self, url: str) -> httpx.Response:
        r = self.http.get(url)
        if r.status_code >= 400:
            raise FeedError(f"HTTP {r.status_code} from {httpx.URL(url).host}")
        return r

    def cik_map(self) -> dict[str, tuple[str, str]]:
        if self._cik_map is None:
            data = self._get("https://www.sec.gov/files/company_tickers.json").json()
            self._cik_map = {str(v["cik_str"]).zfill(10): (v["ticker"].upper(), v["title"]) for v in data.values()}
        return self._cik_map

    def sec_current_8k(self) -> list[dict]:
        url = ("https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=8-K&company=&dateb=&owner=include"
               "&start=0&count=100&output=atom")
        feed = feedparser.parse(self._get(url).content)
        cmap = self.cik_map()
        out = []
        for e in feed.entries:
            title = e.get("title", "")
            m = re.search(r"\((\d{10})\)", title)
            if not m or "(Filer)" not in title:
                continue
            cik = m.group(1)
            if cik not in cmap:
                continue  # not a listed company with a known ticker
            ticker, company = cmap[cik]
            summary = strip_html(e.get("summary", ""))
            items = re.findall(r"Item (\d\.\d\d)", summary)
            link = e.get("link", "")
            out.append(raw_item(
                external_id=f"sec:{e.get('id', link)}", feed="sec_8k", source_id="sec_edgar", publisher="SEC EDGAR",
                headline=f"{company} files Form 8-K (Items {', '.join(items) or 'n/a'})", summary=summary[:1500],
                url=link, published_at=_parse_dt(e.get("updated")), tickers=[ticker], company_name=company,
                sec_items=items, cik=cik))
        return out

    def sec_exhibit_text(self, filing_index_url: str, max_chars: int = 6000) -> str:
        """Fetch the press-release exhibit (EX-99.x) text of an 8-K, if present."""
        base = filing_index_url.rsplit("/", 1)[0]
        try:
            idx = self._get(base + "/index.json").json()
        except Exception:  # noqa: BLE001
            return ""
        names = [i["name"] for i in idx.get("directory", {}).get("item", [])]
        ex = [n for n in names if re.search(r"ex-?99", n, re.I) and n.lower().endswith((".htm", ".html", ".txt"))]
        if not ex:
            return ""
        try:
            return strip_html(self._get(f"{base}/{ex[0]}").text)[:max_chars]
        except Exception:  # noqa: BLE001
            return ""

    def wire_rss(self, source_id: str, url: str) -> list[dict]:
        feed = feedparser.parse(self._get(url).content)
        if feed.bozo and not feed.entries:
            raise FeedError(f"Unparseable feed from {httpx.URL(url).host}")
        out = []
        for e in feed.entries[:100]:
            text = strip_html(e.get("title", "") + " " + e.get("summary", ""))
            tickers = list(dict.fromkeys(EXCHANGE_RE.findall(text)))
            exch = EXCHANGE_NAME_RE.search(text)
            out.append(raw_item(
                external_id=f"{source_id}:{e.get('id') or e.get('link')}", feed=source_id, source_id=source_id,
                publisher=SOURCE_REGISTRY[source_id][0], headline=strip_html(e.get("title", "")),
                summary=strip_html(e.get("summary", ""))[:1500], url=e.get("link", ""),
                published_at=_parse_dt(e.get("published_parsed") or e.get("published") or e.get("updated")),
                tickers=tickers, exchange=exch.group(1) if exch else None))
        return out

    def macro_rss(self, source_id: str, url: str) -> list[dict]:
        feed = feedparser.parse(self._get(url).content)
        if feed.bozo and not feed.entries:
            raise FeedError(f"Unparseable feed from {httpx.URL(url).host}")
        return [raw_item(
            external_id=f"{source_id}:{e.get('id') or e.get('link')}", feed=source_id, source_id=source_id,
            publisher=SOURCE_REGISTRY[source_id][0], headline=strip_html(e.get("title", "")),
            summary=strip_html(e.get("summary", ""))[:1000], url=e.get("link", ""),
            published_at=_parse_dt(e.get("published_parsed") or e.get("updated_parsed") or e.get("published")))
            for e in feed.entries[:30]]


_STOP = {"the", "a", "an", "of", "to", "and", "in", "for", "on", "inc", "corp", "co", "its", "with", "by", "as", "at",
         "is", "reports", "announces", "says"}


def dedupe_key(headline: str, ticker: str | None) -> str:
    words = [w for w in re.findall(r"[a-z0-9$.]+", headline.lower()) if w not in _STOP]
    sig = " ".join(sorted(set(words))[:16])
    return hashlib.sha1(f"{ticker or '-'}|{sig}".encode()).hexdigest()


def safe_json(text: str) -> dict | None:
    m = re.search(r"\{.*\}", text, re.S)
    if not m:
        return None
    try:
        return json.loads(m.group(0))
    except json.JSONDecodeError:
        return None
