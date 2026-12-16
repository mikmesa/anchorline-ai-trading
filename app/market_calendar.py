"""Trading-calendar helpers built on Alpaca's calendar and clock (never fixed IST assumptions)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
IST = ZoneInfo("Asia/Kolkata")


@dataclass(frozen=True)
class Session:
    day: date
    open_utc: datetime
    close_utc: datetime

    @property
    def early_close(self) -> bool:
        return self.close_utc.astimezone(NY).hour < 16


def parse_calendar(rows: list[dict]) -> list[Session]:
    out = []
    for r in rows:
        d = date.fromisoformat(r["date"])
        o = datetime.combine(d, datetime.strptime(r["open"], "%H:%M").time(), NY)
        c = datetime.combine(d, datetime.strptime(r["close"], "%H:%M").time(), NY)
        out.append(Session(d, o.astimezone(timezone.utc), c.astimezone(timezone.utc)))
    return sorted(out, key=lambda s: s.day)


class TradingCalendar:
    def __init__(self, sessions: list[Session]):
        self.sessions = sessions
        self._by_day = {s.day: s for s in sessions}

    @classmethod
    def from_broker(cls, broker, around: date | None = None) -> "TradingCalendar":
        around = around or datetime.now(NY).date()
        rows = broker.get_calendar(around - timedelta(days=10), around + timedelta(days=20))
        return cls(parse_calendar(rows))

    def session(self, d: date) -> Session | None:
        return self._by_day.get(d)

    def is_trading_day(self, d: date) -> bool:
        return d in self._by_day

    def current_or_next(self, now: datetime) -> Session | None:
        for s in self.sessions:
            if s.close_utc > now:
                return s
        return None

    def session_for(self, now: datetime) -> Session | None:
        s = self._by_day.get(now.astimezone(NY).date())
        if s and s.open_utc <= now < s.close_utc:
            return s
        return None

    def nth_session_from(self, start: date, n: int) -> Session | None:
        """n=1 returns the start session itself (entry day counts as day one)."""
        days = [s for s in self.sessions if s.day >= start]
        return days[n - 1] if len(days) >= n else None

    def previous_session(self, d: date) -> Session | None:
        prev = [s for s in self.sessions if s.day < d]
        return prev[-1] if prev else None


def exit_deadline(cal: TradingCalendar, entry_day: date, max_sessions: int, buffer_minutes: int,
                  pilot_end: date) -> tuple[Session, datetime]:
    """Latest permitted exit session and the forced-exit timestamp (close minus buffer)."""
    target = cal.nth_session_from(entry_day, max_sessions)
    final_pilot = cal.session(pilot_end) or cal.previous_session(pilot_end + timedelta(days=1))
    if target is None or (final_pilot and target.day > final_pilot.day):
        target = final_pilot if final_pilot and final_pilot.day >= entry_day else cal.session(entry_day)
    assert target is not None
    return target, target.close_utc - timedelta(minutes=buffer_minutes)


def fmt_ist(dt: datetime | None) -> str:
    if not dt:
        return "—"
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(IST).strftime("%d %b %Y %H:%M IST")


def fmt_ny(dt: datetime | None) -> str:
    if not dt:
        return "—"
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(NY).strftime("%d %b %H:%M ET")


def fmt_both(dt: datetime | None) -> str:
    if not dt:
        return "—"
    return f"{fmt_ist(dt)} · {fmt_ny(dt)}"
