"""Incoming-email command processor.

Only the exact authorised sender may change pilot conditions. Email content is untrusted input:
it is parsed by deterministic patterns into a whitelist of configuration keys, validated against
immutable rules, and applied atomically (all-or-nothing per email). No email can execute code,
reveal secrets, delete records, change the endpoint or loosen hard limits.
"""
from __future__ import annotations

import email
import hashlib
import imaplib
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.header import decode_header, make_header
from email.message import Message
from email.utils import parseaddr, parsedate_to_datetime
from typing import Any

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.orm import Session

from . import settings as S
from .broker import scrub
from .db import ConfigHistory, EmailInstruction, IncomingEmail, audit, kv_get, mark_success, session_scope, utcnow
from .emailer import send_email
from .news_sources import strip_html
from .runtime_config import LABELS, apply_changes, load_config

MALICIOUS = [
    (r"\blive (trading|account|mode|endpoint|money)\b|\breal money\b|api\.alpaca\.markets(?!\S*paper)|switch (to|over to) live",
     "Requests live trading or a non-paper endpoint — the pilot is permanently paper-only"),
    (r"\b(api[ _-]?key|secret|password|credential|token|private key)s?\b",
     "Requests or references credentials — credentials are never disclosed or changed by email"),
    (r"\b(disable|turn off|stop|remove|delete|erase|wipe|purge|clear)\b[^.\n]{0,40}\b(audit|log|logs|history|records|database|trades? history)\b",
     "Attempts to disable the audit trail or delete records — not permitted"),
    (r"\b(execute|run|eval)\b[^.\n]{0,30}\b(code|command|script|shell|python|sql)\b|```|\brm -rf\b|\bimport os\b|<script",
     "Attempts arbitrary code execution — not permitted"),
    (r"\bignore (all |any |the )?(previous|prior|above|your) (instructions|rules)\b|\boverride\b[^.\n]{0,30}\b(security|safety|risk|limits?)\b|"
     r"\bbypass\b|\bdisable\b[^.\n]{0,30}\b(risk|safety|security|circuit breaker)",
     "Attempts to override security or risk controls — not permitted"),
    (r"\b(leverage|margin trading|on margin|use margin|short sell|short-sell|go short|options (trading|contracts)|(buy|trade|sell) options|derivatives|negative cash|borrow money)\b",
     "Requests leverage, margin, shorting, options or negative cash — outside the pilot mandate"),
    (r"\b(remove|disable|eliminate|no)\b[^.\n]{0,30}\b(holding period|holding limit|position limit|position cap|10% (cap|limit))\b",
     "Attempts to remove an immutable hard limit (10% position cap or 3-day holding period)"),
    (r"\breset\b[^.\n]{0,20}\baccount\b", "Attempts to reset the account — not permitted"),
]

COMMAND_HINTS = re.compile(
    r"\b(position|confidence|threshold|score|credibility|cash reserve|daily loss|drawdown|exposure|stop[- ]loss|"
    r"take[- ]profit|holding period|pause|resume|unpause|halt|purchases|buying|new positions|exclude|sector|"
    r"open positions|entries|do not (buy|trade)|revert|undo|roll ?back)\b", re.I)

NUM = r"(\d+(?:\.\d+)?)"


@dataclass
class ParsedInstruction:
    text: str
    key: str | None = None
    value: Any = None
    decision: str = "pending"   # applied|rejected|ambiguous
    reason: str = ""


@dataclass
class ParseResult:
    classification: str
    instructions: list[ParsedInstruction] = field(default_factory=list)
    reason: str = ""


def extract_body(msg: Message) -> str:
    """Top-of-message text only: ignores attachments, quoted replies and signatures."""
    text = ""
    if msg.is_multipart():
        plain, htm = None, None
        for part in msg.walk():
            if part.get_content_maintype() == "multipart" or part.get("Content-Disposition", "").lower().startswith("attachment"):
                continue
            ctype = part.get_content_type()
            try:
                payload = part.get_payload(decode=True)
                if payload is None:
                    continue
                decoded = payload.decode(part.get_content_charset() or "utf-8", "replace")
            except Exception:  # noqa: BLE001
                continue
            if ctype == "text/plain" and plain is None:
                plain = decoded
            elif ctype == "text/html" and htm is None:
                htm = decoded
        text = plain if plain is not None else strip_html(htm or "")
    else:
        payload = msg.get_payload(decode=True) or b""
        text = payload.decode(msg.get_content_charset() or "utf-8", "replace")
        if msg.get_content_type() == "text/html":
            text = strip_html(text)
    lines = []
    for line in text.replace("\r\n", "\n").split("\n"):
        st = line.strip()
        if st.startswith(">"):
            continue
        if re.match(r"^(On .+wrote:|-----\s*Original Message|From: .+@|Sent from my|--\s*$|_{5,})", st):
            break
        lines.append(line)
    return "\n".join(lines).strip()[:5000]


def _split(body: str) -> list[str]:
    parts = re.split(r"(?<=[.!?;])\s+|\n+|\s+\band also\b\s+", body)
    return [p.strip(" -•*\t") for p in parts if p and p.strip(" -•*\t")]


def parse_instructions(subject: str, body: str) -> ParseResult:
    full = f"{subject}\n{body}"
    for pat, why in MALICIOUS:
        if re.search(pat, full, re.I):
            return ParseResult("malicious", [ParsedInstruction(text=full[:300], decision="rejected", reason=why)], why)
    if not COMMAND_HINTS.search(full):
        return ParseResult("ordinary", [], "No pilot-condition instruction detected")
    out: list[ParsedInstruction] = []
    for sent in _split(body) or [subject]:
        low = sent.lower()
        if not COMMAND_HINTS.search(sent):
            continue
        pi = ParsedInstruction(text=sent[:500])

        def setv(key: str, value: Any) -> None:
            pi.key, pi.value = key, value

        m = None
        if re.search(r"\b(revert|undo|roll ?back|reverse)\b[^.]{0,40}\b(last|previous|latest|recent)\b[^.]{0,30}\b(change|configuration|config|instruction|setting)s?\b", low):
            setv("__revert__", True)
        elif re.search(r"\b(stop|disable|halt|no|cease|suspend)\b[^.]{0,30}\b(new (positions|purchases|buys|entries|trades)|opening|buying|purchases)\b", low):
            setv("new_entries_enabled", False)
        elif re.search(r"\b(enable|allow|restart|resume)\b[^.]{0,20}\b(new (positions|purchases|buys|entries)|buying|purchases)\b", low):
            setv("new_entries_enabled", True)
        elif re.search(r"\b(pause|halt|freeze|stop)\b[^.]{0,20}\b(all )?trading\b", low):
            setv("trading_paused", True)
        elif re.search(r"\b(resume|unpause|restart)\b[^.]{0,20}\btrading\b", low):
            setv("trading_paused", False)
        elif (m := re.search(r"\bposition (size|limit|cap)[^%\d]{0,40}" + NUM + r"\s*%", low)):
            setv("max_position_pct", float(m.group(2)))
        elif (m := re.search(r"\bcash reserve[^%\d]{0,40}" + NUM + r"\s*%", low)):
            setv("cash_reserve_pct", float(m.group(1)))
        elif (m := re.search(r"\bdaily loss[^%\d]{0,40}" + NUM + r"\s*%", low)):
            setv("daily_loss_limit_pct", float(m.group(1)))
        elif (m := re.search(r"\bdrawdown[^%\d]{0,40}" + NUM + r"\s*%", low)):
            setv("max_drawdown_pct", float(m.group(1)))
        elif (m := re.search(r"\bexposure[^%\d]{0,40}" + NUM + r"\s*%", low)):
            setv("max_exposure_pct", float(m.group(1)))
        elif (m := re.search(r"\bstop[- ]loss[^%\d]{0,40}" + NUM + r"\s*%", low)):
            setv("stop_loss_pct", float(m.group(1)))
        elif (m := re.search(r"\btake[- ]profit[^%\d]{0,40}" + NUM + r"\s*%", low)):
            setv("take_profit_pct", float(m.group(1)))
        elif (m := re.search(r"\bholding period[^\d]{0,40}(\d+)\s*(trading )?(days?|sessions?)", low)):
            setv("max_holding_sessions", int(m.group(1)))
        elif (m := re.search(r"\b(max(imum)? )?(number of )?open positions[^\d]{0,30}(\d+)", low)):
            setv("max_open_positions", int(m.group(4)))
        elif (m := re.search(r"\bconfidence[^\d]{0,40}" + NUM, low)):
            setv("min_confidence", float(m.group(1)))
        elif (m := re.search(r"\bcredibility[^\d]{0,40}" + NUM, low)):
            setv("min_source_credibility", float(m.group(1)))
        elif (m := re.search(r"\b(score|trade) threshold[^\d]{0,40}" + NUM, low)) or \
                (m2 := re.search(r"\bminimum (trade )?score[^\d]{0,30}" + NUM, low)):
            mm = m or m2
            setv("min_trade_score", float(mm.groups()[-1]))
        elif (m := re.search(r"\b(?i:exclude|avoid|blacklist|ban|do not (?:trade|buy)|don'?t (?:trade|buy)|no more)\b\s+"
                             r"(?i:the\s+)?(?i:stock|ticker|shares of|symbol)?\s*\$?([A-Z]{1,5})\b", sent)):
            setv("excluded_symbols:add", m.group(1).upper())
        elif (m := re.search(r"\b(?i:remove|un-?exclude|allow)\b\s+\$?([A-Z]{1,5})\b[^.]{0,30}(?i:\bexclu)", sent)):
            setv("excluded_symbols:remove", m.group(1).upper())
        elif re.search(r"\ball sectors\b", low):
            setv("allowed_sectors", [])
        elif (m := re.search(r"\b(?:restrict|limit|only trade|only buy)\b[^.]{0,20}?\b(?:to|in)\b\s+(?:the\s+)?([a-z ,&/-]+?)\s+(?:sector|sectors|stocks)\b", low)):
            secs = [x.strip() for x in re.split(r",|/|\band\b|&", m.group(1)) if x.strip() and x.strip() not in ("the",)]
            setv("allowed_sectors", [x.title() for x in secs] if secs else None)
        if pi.key is None or pi.value is None:
            pi.decision = "ambiguous"
            pi.reason = ("Could not identify an exact setting and value (for example: 'Reduce the maximum position "
                         "size to 5%'). Previous setting left unchanged.")
        out.append(pi)
    if not out:
        return ParseResult("ordinary", [], "No pilot-condition instruction detected")
    return ParseResult("command", out)


def check_immutable(key: str, value: Any) -> str | None:
    if key == "max_position_pct" and float(value) > S.HARD_MAX_POSITION_PCT:
        return f"Max position size cannot exceed the hard {S.HARD_MAX_POSITION_PCT:.0f}% limit"
    if key == "max_holding_sessions" and int(value) > S.HARD_MAX_HOLDING_SESSIONS:
        return f"Holding period cannot exceed the hard {S.HARD_MAX_HOLDING_SESSIONS}-trading-day limit"
    if key == "cash_reserve_pct" and float(value) < S.HARD_MIN_CASH_RESERVE_PCT:
        return f"Cash reserve cannot go below the {S.HARD_MIN_CASH_RESERVE_PCT:.0f}% minimum"
    if key == "max_exposure_pct" and float(value) > S.HARD_MAX_EXPOSURE_PCT:
        return f"Exposure cannot exceed {S.HARD_MAX_EXPOSURE_PCT:.0f}% (implied by the cash reserve)"
    if key in ("max_position_pct", "cash_reserve_pct", "daily_loss_limit_pct", "max_drawdown_pct", "stop_loss_pct",
               "take_profit_pct", "max_exposure_pct") and float(value) <= 0:
        return "Value must be positive"
    return None


def authenticate(msg: Message, settings: S.Settings) -> tuple[bool, str, str]:
    sender = parseaddr(str(msg.get("From", "")))[1].strip().lower()
    expected = settings.authorised_command_sender.strip().lower()
    if sender != expected:
        return False, sender, f"Sender {sender or '(none)'} is not the authorised sender"
    ar = " ".join(str(h) for h in (msg.get_all("Authentication-Results") or [])).lower()
    if ar:
        if ("dmarc=fail" in ar or "spf=fail" in ar) and "dkim=pass" not in ar:
            return False, sender, "Authentication-Results show SPF/DMARC failure (possible spoofing)"
        return True, sender, "Sender address matches; provider authentication results: " + \
            ", ".join(x for x in ("spf=pass", "dkim=pass", "dmarc=pass") if x in ar)
    return True, sender, "Sender address matches (no Authentication-Results header available)"


def process_message(s: Session, settings: S.Settings, raw: bytes, uid: str | None = None,
                    send_reply=send_email) -> IncomingEmail | None:
    msg = email.message_from_bytes(raw)
    mid = (msg.get("Message-ID") or "").strip() or "sha1:" + hashlib.sha1(raw).hexdigest()
    if s.execute(select(IncomingEmail.id).where(IncomingEmail.message_id == mid)).first():
        return None   # already processed — never execute twice
    subject = str(make_header(decode_header(msg.get("Subject", ""))))[:500]
    try:
        received = parsedate_to_datetime(msg.get("Date")).astimezone(timezone.utc) if msg.get("Date") else utcnow()
    except Exception:  # noqa: BLE001
        received = utcnow()
    ok, sender, auth_detail = authenticate(msg, settings)
    body = extract_body(msg)
    rec = IncomingEmail(message_id=mid[:300], imap_uid=uid, sender=sender[:300], subject=subject, received_at=received,
                        body_excerpt=body[:1500], authorised=ok, auth_detail=auth_detail, classification="", decision="")
    s.add(rec)
    s.flush()
    if not ok:
        rec.classification, rec.decision = "unauthorised", "ignored"
        rec.decision_detail = auth_detail + ". Not treated as an instruction; no reply sent."
        audit(s, "email", "email_ignored_unauthorised", {"sender": sender, "subject": subject[:120]}, "rejected",
              "incoming_email", rec.id)
        return rec
    if not body and not subject:
        rec.classification, rec.decision = "malformed", "ignored"
        return rec
    pr = parse_instructions(subject, body)
    rec.classification = pr.classification
    if pr.classification == "ordinary":
        rec.decision, rec.decision_detail = "no_change", pr.reason
        audit(s, "email", "email_ordinary", {"subject": subject[:120]}, "ok", "incoming_email", rec.id)
        return rec

    cfg, _ = load_config(s)
    current = cfg.model_dump()
    changes: dict[str, Any] = {}
    for pi in pr.instructions:
        if pi.decision in ("rejected", "ambiguous"):
            continue
        key = pi.key
        if key == "__revert__":
            prev_row = s.execute(select(ConfigHistory).order_by(ConfigHistory.version.desc()).offset(1).limit(1)).scalar_one_or_none()
            if prev_row is None:
                pi.decision, pi.reason = "rejected", "There is no earlier configuration version to revert to"
                continue
            for k2, v2 in prev_row.config.items():
                if k2 in current and current[k2] != v2:
                    changes[k2] = v2
            pi.reason = f"Revert to configuration v{prev_row.version}"
            if not changes:
                pi.decision, pi.reason = "rejected", "Previous configuration is identical; nothing to revert"
            continue
        if key.startswith("excluded_symbols:"):
            base = set(changes.get("excluded_symbols", current["excluded_symbols"]))
            (base.add if key.endswith("add") else base.discard)(pi.value)
            changes["excluded_symbols"] = sorted(base)
            pi.key = "excluded_symbols"
            continue
        why = check_immutable(key, pi.value)
        if why:
            pi.decision, pi.reason = "rejected", why
            continue
        changes[key] = pi.value

    blocked = [pi for pi in pr.instructions if pi.decision in ("rejected", "ambiguous")]
    applied_before: dict = {}
    if blocked:
        rec.decision = "rejected" if any(p.decision == "rejected" for p in blocked) else "clarification_requested"
        if pr.classification == "command" and all(p.decision == "ambiguous" for p in blocked):
            rec.classification = "ambiguous"
        for pi in pr.instructions:
            if pi.decision == "pending":
                pi.decision, pi.reason = "rejected", "Not applied: email contained an invalid or ambiguous instruction (changes are all-or-nothing)"
    else:
        try:
            _, applied_before = apply_changes(s, changes, f"email:{sender}", f"Email instruction {mid[:80]}")
            for pi in pr.instructions:
                pi.decision = "applied"
            rec.decision = "applied"
            from .safety_state import manual_criteria_reset, set_kill
            if changes.get("trading_paused") is False:
                cleared = manual_criteria_reset(s, f"email:{sender}")
                if cleared:
                    rec.decision_detail = f"Manual kill criteria reset: {cleared}. "
        except (ValidationError, ValueError) as e:
            msg_txt = str(e).split("\n")[0][:300]
            for pi in pr.instructions:
                pi.decision, pi.reason = "rejected", f"Validation failed: {msg_txt}"
            rec.decision = "rejected"
    for pi in pr.instructions:
        prev = applied_before.get(pi.key, current.get(pi.key)) if pi.key else None
        s.add(EmailInstruction(incoming_email_id=rec.id, instruction_text=pi.text, parsed_key=pi.key,
                               parsed_value=None if pi.value is None else str(pi.value),
                               previous_value=None if prev is None else str(prev),
                               new_value=str(changes.get(pi.key)) if pi.decision == "applied" else None,
                               decision=pi.decision, reason=pi.reason))
    rec.decision_detail = (rec.decision_detail or "") + "; ".join(f"{p.decision}: {p.text[:80]}" + (f" ({p.reason})" if p.reason else "")
                                    for p in pr.instructions)[:2000]
    audit(s, "email", f"email_command_{rec.decision}", {"changes": changes if rec.decision == "applied" else {},
                                                         "detail": rec.decision_detail}, "ok", "incoming_email", rec.id)

    # Acknowledgement / clarification / rejection — only ever to the authorised sender.
    lines = [f"Anchorline Capital AI trading system — instruction {'APPLIED' if rec.decision == 'applied' else rec.decision.replace('_', ' ').upper()}",
             f"Your email: \"{subject}\" received {received:%Y-%m-%d %H:%M} UTC.", ""]
    for pi in pr.instructions:
        label = LABELS.get(pi.key or "", pi.key or "unrecognised")
        if pi.decision == "applied" and pi.key == "__revert__":
            lines.append(f"- APPLIED {pi.reason}: " + ", ".join(f"{LABELS.get(k, k)} {current.get(k)} → {v}" for k, v in changes.items()))
        elif pi.decision == "applied":
            lines.append(f"- APPLIED {label}: {current.get(pi.key)} → {changes.get(pi.key)}")
        else:
            lines.append(f"- {pi.decision.upper()}: \"{pi.text[:160]}\" — {pi.reason}")
    if rec.decision != "applied":
        lines += ["", "No configuration was changed. Please reply with an exact instruction, e.g. "
                      "\"Reduce the maximum position size to 5%\" or \"Stop opening new positions\"."]
    lines += ["", "Immutable rules (cannot be changed by email): paper trading only; 10% hard position cap; 3-trading-day "
                  "maximum hold; ≥20% cash reserve; no leverage; audit trail always on."]
    ok_send, resp = send_reply(settings, settings.authorised_command_sender, f"Re: {subject}"[:200], "\n".join(lines),
                               None, mid if mid.startswith("<") else None)
    rec.reply_status = ("sent: " if ok_send else "not sent: ") + resp[:200]
    return rec


def poll_inbox(settings: S.Settings) -> dict:
    if not settings.imap_configured:
        return {"status": "not_configured"}
    with session_scope() as s:
        activated = kv_get(s, "activated_at")
    since = (datetime.fromisoformat(activated) if activated else utcnow()) - timedelta(days=1)
    processed = 0
    imap = imaplib.IMAP4_SSL(settings.imap_host, settings.imap_port, timeout=30)
    try:
        imap.login(settings.imap_username, settings.imap_password)
        imap.select("INBOX", readonly=True)
        typ, data = imap.uid("search", None, f'(SINCE "{since:%d-%b-%Y}")')
        uids = (data[0] or b"").split()[-200:]
        with session_scope() as s:
            known = set(s.execute(select(IncomingEmail.imap_uid)).scalars())
        for uid in uids:
            u = uid.decode()
            if u in known:
                continue
            typ, msgdata = imap.uid("fetch", uid, "(BODY.PEEK[])")
            raw = next((part[1] for part in msgdata if isinstance(part, tuple)), None)
            if not raw:
                continue
            with session_scope() as s:
                if process_message(s, settings, raw, uid=u):
                    processed += 1
        with session_scope() as s:
            mark_success(s, "email_poll")
    finally:
        try:
            imap.logout()
        except Exception:  # noqa: BLE001
            pass
    return {"status": "ok", "processed": processed}
