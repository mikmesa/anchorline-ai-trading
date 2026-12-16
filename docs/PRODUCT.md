# Anchorline Capital — product decisions

This is the reasoning behind the build. Live evidence is in the dashboards: **/assessment** (outcomes, baseline,
measurement, kill criteria, assumptions), **/assessment/trust**, **/assessment/governance**, **/admin/evaluation**
and **/admin/learning**. Those pages compute every figure from stored records. This file contains no results.

## 1. The three Ps
- **Person**: Karthik (investment head, primary user), Mr Anand (owner), the investment committee (governance)
  and the 14 families (beneficiaries).
- **Problem**: News research takes about 2 hours of manual work every trading day. Decisions must be backed by
  evidence. US market hours fall overnight in India. One bad decision must not damage the portfolio. The committee
  needs to trace every trade. Source quality should improve with experience.
- **Promise**: An autonomous, evidence-driven paper-trading system that tries to grow the practice portfolio within
  the committee's constraints, keeps an auditable decision trail and reports what it did. Users should feel
  confident, in control and well informed. Positive returns are not promised.

## 2. Five pre-build decisions
| Decision | Choice |
|---|---|
| A. Outcome | Nine outcomes (see /assessment): growth where justified, constraints always held, every position justified by news published before the decision, exits within 3 sessions, independent verifiability, a daily pre-open report, autonomous email instructions, source learning that changes future assessment, operation without an analyst. |
| B. Baseline | $100,000 pilot capital. Actual Alpaca equity, cash, positions and open orders are captured at the first successful sync. Manual research of ~2 h/day is stated by the firm, not measured. The activation timestamp is recorded. Nothing before activation is claimed. Costs are tracked from activation. |
| C. Workflow | Discover → collect evidence → validate (completeness, freshness, identity, credibility, duplicates, contradictions, link) → identify event → score → independent risk check → execute (idempotent client order id) → reconcile fills → monitor → exit (stop, target, 3-session limit, adverse news, pilot end) → learn → report. |
| D. Measurement | Financial, decision-quality and operational metrics are kept separate (see /assessment). A technically successful trade is not counted as a good decision. |
| E. Kill criteria | Ten criteria, each with a level (warning, pause_entries or shutdown) and a recovery rule (auto or manual). Exits continue under pause_entries. Shutdown is reserved for a wrong brokerage environment and database corruption. No AI component can override a criterion. Defined in `app/safety_state.py`. |

## 3. Nine-check opportunity assessment
**This list is inferred from the brief. It is not the official classroom checklist.**

| Check | Assessment | Confidence |
|---|---|---|
| Real, frequent problem | 2 h/day of manual research is a recurring cost | Medium (stated, not measured) |
| Clear user | Karthik operates it; owner and families consume it | High |
| Measurable outcome | Round trips, risk violations, report delivery and signal accuracy are all recorded | High |
| Data available | Free public feeds plus Alpaca News. GlobeNewswire blocks bots; SEC needs a contact User-Agent | **Weak: coverage is thinner than a paid terminal** |
| AI adds value over rules | The deterministic rules decide. The LLM is an optional veto only | **Weak: value of the LLM is unproven** |
| Errors are tolerable | Paper money, hard limits, kill criteria | High |
| Can be verified | Original URL and timestamp, stored checks, Alpaca order ids | High |
| Feasible in the time | Built and tested. Deployment depends on credentials | Medium |
| Worth the cost | ~$7/month hosting plus optional LLM | **Uncertain: no evidence yet that returns or time savings exceed the cost** |

## 4. Component map
| Component | Purpose | Input → Output | Method | Fails how | Tests |
|---|---|---|---|---|---|
| `news_sources` | Collect news | Feeds → raw items with original timestamp | RSS/Atom/REST; items without a timestamp are skipped | Feed error logged per poll; other feeds continue | unit |
| `classifier` | Identify the event | Text → category, direction, confidence | Rules; optional LLM veto | LLM failure → rules only | unit + eval |
| `decision.analysis_gate` | Early rejection | Classification → analysed / rejected / bearish_signal | Deterministic | — | eval |
| `evidence` | Is there enough evidence? | Event + asset + quote → sufficiency report | 11 required checks, ≤3 research iterations, ≤4 queries, 20 s | Insufficient → no trade, plus an escalation if otherwise qualifying | eval + unit |
| `scoring` / `decision.score_and_gate` | Explainable score | Factors → 0–100 with breakdown | Weights 20/25/20/15/10/10, threshold 75 | — | eval |
| `risk` | Independent limits | Account, quote, config → size or rejection | Deterministic; sizes down to fit | Missing data → reject | unit + eval |
| `engine` execution | Place and reconcile orders | Approved trade → Alpaca order, fills | Order row committed before POST; timeouts reconciled by client id | Never resubmits blindly | integration |
| `safety_state` | Kill criteria, escalations, backups | State → kill level | Deterministic rules | Fails closed | unit |
| `learning` | Improve with experience | Closed trade → learning record, bounded adjustments | Return vs SPY; credibility ±3; materiality ±10 | Never touches hard limits | unit |
| `commands` | Email instructions | IMAP → applied, rejected or clarification | Exact sender plus SPF/DMARC; whitelist and immutable bounds | Ambiguous → clarification reply | unit + eval |
| `emailer` | Reports | DB → 24-item report | SMTP or Resend; idempotent per day | Retries with backoff; shown on dashboard | unit |
| `web` | Stakeholder views | DB → pages | Read-only public view with redaction | — | integration |

No component was added that the outcomes do not need. There is no chain of supervising agents. Monitoring uses
an external health check (`/health`) plus a heartbeat.

## 5. Build vs buy
- **Bought/used**: Alpaca (broker, market data, news, calendar), Render (hosting, disk), Gmail or Resend (email),
  Anthropic API (optional).
- **Built**: the evidence rules, risk engine, kill criteria and audit trail. These are the firm's own controls.
  Outsourcing them would make decisions unverifiable.
- **Not bought (yet)**: a paid news terminal. It is the main improvement if free-feed coverage proves too thin
  (see the assumptions register).

## 6. Production readiness
- Bounded retries apply to read-only Alpaca calls only (3 attempts with backoff; Retry-After is honoured). Order
  POSTs are never retried blindly.
- Concurrency: database job locks with a lease; one uvicorn worker; no DB session is held open during network
  calls.
- Spending cap: `LLM_DAILY_BUDGET_USD`. Token usage and costs go into a ledger with the basis stated (metered,
  estimated, allocated or unknown).
- Backups: SQLite online backup every 6 hours, keeping 12. Each backup gets a restore test (copy, integrity_check,
  row-count comparison).
- Kill switch: `KILL_SWITCH=true` env var or an email saying "pause trading". Configuration rollback: email
  "undo the last configuration change".
- Deployment rollback: Render's previous deploy. The database schema migrates additively only.

## 7. Escalation without approval gates
No human approval is required to trade. Escalation records are created when evidence is insufficient for an
otherwise-qualifying event, a kill criterion triggers, a backup fails or a critical evaluation case fails. They
show on /admin/escalations and in the daily review.
