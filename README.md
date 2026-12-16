# Anchorline Capital — Autonomous AI Event-Driven Trading (PAPER)

An autonomous, auditable US-equity **paper-trading** system for Anchorline Capital's $100,000 Alpaca paper
account (pilot 14–18 Dec 2026). It reads regulatory filings, official company releases, financial and macro
news; identifies specific, material events; scores them with an explainable model; passes every proposal
through an independent risk engine; executes real orders on the **Alpaca paper** API; closes every position
within three US trading sessions; learns source credibility from completed trades; emails a daily
pre-market report; applies authorised email instructions; and serves three role-based dashboards.

> **Paper trading only.** The only trading endpoint the code will ever call is
> `https://paper-api.alpaca.markets`. Any other value disables trading at startup. There is no live fallback.

## For evaluators
Open the deployed URL. The start page (`/`) is a **read-only, redacted assessment view that needs no login**. It
links to the investment-head, owner and family views and to the Outcomes, Trust-audit, Evaluation, Learning,
Kill-criteria and Data & security pages. Nothing on those pages can change the system. Configuration changes only
through authenticated email from the authorised sender, and API/cron endpoints stay protected. Set
`PUBLIC_ASSESSMENT=false` to require login everywhere. Product reasoning: [docs/PRODUCT.md](docs/PRODUCT.md).

Evaluation harness: `python -m app.evaluation` (add `--failed-only` to re-run the failures from the latest stored
run). It also runs automatically at every startup.

## Architecture (single deployable service)

```
FastAPI (uvicorn, 1 worker) ─┬─ Dashboard (Jinja2, server-rendered, session auth, roles: admin/family/owner)
                             ├─ /health, /heartbeat (public, no secrets)
                             └─ APScheduler (in-process) ── DB job locks + scheduler_executions log
                                   ├─ news_alpaca (2 min) ─┐
                                   ├─ news_filings_wires (5 min) ─┼─► news_events (dedupe, source credibility)
                                   ├─ news_macro (30 min) ─┘
                                   ├─ analyse_events (1 min): rules classifier (+ optional LLM cross-check)
                                   ├─ trading_cycle (1 min): reconcile orders → fills → positions → exits → entries
                                   ├─ email_poll (1 min): IMAP → authenticate → parse → validate → apply → ack
                                   ├─ reports (1 min check): 50 min before the open (Alpaca calendar) + final summary
                                   ├─ snapshot_costs_health (5 min) · end_of_day (after close) · heartbeat
SQLite on a persistent disk (or PostgreSQL via DATABASE_URL) — SQLAlchemy models in app/db.py
```

| Module | Purpose |
|---|---|
| `app/settings.py` | Env settings + **immutable pilot rules** (paper URL, 10% cap, 20% cash floor, 3-session hold, pilot dates) |
| `app/broker.py` | Alpaca paper REST client, endpoint validation, startup safety check, secret scrubbing |
| `app/news_sources.py` | SEC EDGAR 8-K feed (+ EX-99 exhibits), Alpaca News (Benzinga), PR Newswire / GlobeNewswire / Business Wire, Federal Reserve, BLS |
| `app/classifier.py` | Deterministic event classifier (rules-v1) and optional LLM cross-check |
| `app/scoring.py` | Explainable 100-point score (weights below) |
| `app/risk.py` | Independent risk engine, circuit breakers, exit rules |
| `app/engine.py` | Pipeline, idempotent execution, reconciliation, exits, round-trip accounting |
| `app/learning.py` | Bounded Bayesian source-credibility learning |
| `app/emailer.py` / `app/commands.py` | Daily/final reports; incoming instruction processor |
| `app/costs.py` | Cost ledger (metered / estimated / fixed-allocated / unknown) |
| `app/jobs.py` | Scheduler, job locks, restart recovery |
| `app/web.py` + `templates/` | Dashboards and APIs |

### Trade scoring (weights sum to 100%)
Source reliability 20% · Event materiality 25% · Directional clarity 20% · Freshness 15% ·
Market/liquidity suitability 10% · Independent corroboration 10%.
Eligibility (configurable, logged with every proposal): score ≥ 75, source credibility ≥ 70, confidence ≥ 60,
directional clarity ≥ 60, bullish (long-only), published ≤ 240 min ago, not already priced in (≤ +8% vs prior
close), no market contradiction (≥ −2.5%), no contradictory credible news, then **all** risk checks.
Bearish credible news on a held stock triggers an exit. Unverified sources can never trigger a trade.
Syndicated copies are deduplicated and never count as corroboration.

### Risk engine (deterministic; AI cannot override)
Position ≤ 5% target / **10% hard** of *current* equity incl. pending orders · cash after trade ≥ 20% of equity
(incl. pending orders and a cost buffer) · total exposure ≤ 60% · max 10 open positions · one position per ticker ·
US-listed common stock on NYSE/NASDAQ/ARCA/AMEX/BATS, price ≥ $5, 20-day ADV ≥ $20M, spread ≤ 0.6%, quote ≤ 120 s
old · market open and ≥ 60 min to close · circuit breakers: safety check, DB, reconciliation discrepancy, stale data,
daily loss 2%, drawdown 5%. Orders: marketable **limit** entries (ask + 0.2%), unique deterministic
`client_order_id` written to the DB before submission; after a timeout the order is looked up, never resubmitted.

### Exits
Stop-loss 2%, take-profit 4%, credible adverse news, **max holding period** (entry session = day 1; default 2,
hard 3 sessions, from Alpaca's calendar; forced exit 15 min before the deadline session's close) and
**pilot-end liquidation** before the 18 Dec close. Exits run even when entries are blocked.

### Completed trades
A completed trade = Alpaca-confirmed entry fill(s) fully exited by Alpaca-confirmed fill(s), linked in one
`trades` row. Unfilled/cancelled/rejected orders and adopted external positions are not counted.

### Source learning
`credibility = (initial×20 + 100×correct + 50×neutral) / (20 + outcomes)`, each update capped at ±3 points,
clamped to 0–100. "Correct" uses the excess return vs SPY so market-wide moves don't punish a source.
Factual accuracy is tracked separately (recorded as "not disputed" unless contradicted).

## Setup

```bash
python3.12 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in values; never commit .env
set -a; . ./.env; set +a
uvicorn app.main:app --port 8000
pytest -q
```

## Deployment (Render, always-on)
`render.yaml` defines one **paid starter** web service (free instances sleep and must not run a trading scheduler)
with a 1 GB persistent disk at `/var/data`, `/health` health check and auto-deploy from GitHub. Enter secrets
in the Render dashboard (they are `sync: false`). Keep exactly **one** instance.

## Operational runbook
* **Health:** `GET /health` (scheduler heartbeat, last success of each component, trading enabled flag).
* **Trading disabled banner:** open *System health* → safety check rows show the failing check.
* **Reconciliation discrepancy:** new entries stop automatically; compare *Orders & fills* with Alpaca;
  the flag clears automatically once Alpaca and internal quantities agree.
* **Pause:** Karthik emails "Pause trading" (exits continue) or "Stop opening new positions".
* **Restart:** safe at any time — config reloads from the DB, orders/positions are reconciled with Alpaca, missed
  reports are caught up (never backdated), no order is replayed.
* **Feeds:** a failing feed is recorded as `error` in *Sources → Feed polling log* and never shown as successful.

## Security notes
Secrets only from environment variables; scrubbed from errors and logs; never stored, emailed or rendered.
Passwords are scrypt-hashed in memory at startup and compared in constant time; signed session cookies;
server-side role checks on every route (family users cannot reach admin pages or APIs). Email commands are
accepted only from the authorised sender (with SPF/DKIM/DMARC results honoured when present), only from the
unquoted top of the message, only for whitelisted settings, validated against immutable rules, applied
atomically, and acknowledged to the authorised sender only.

## Honest limitations
* The deterministic classifier is keyword/numeric based; nuanced releases are often classified neutral (no trade).
* Alpaca's free IEX quotes can have wider spreads than the consolidated market; liquidity uses SIP daily bars.
* Paper fills do not reproduce real market impact; no commissions are assumed.
* The system was activated on 16 Dec 2026; no activity is claimed for 14–15 Dec.
