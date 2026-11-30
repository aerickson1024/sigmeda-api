"""NYSE trading-day schedule shared by the symbols sync and the option volume job."""

from datetime import date, datetime, time, timedelta

import holidays

_NYSE_HOLIDAYS = holidays.financial_holidays("NYSE")


def is_trading_day(day: date) -> bool:
    return day.weekday() < 5 and day not in _NYSE_HOLIDAYS


def next_run(now: datetime, run_at: time) -> datetime:
    candidate = datetime.combine(now.date(), run_at)
    if candidate <= now:
        candidate += timedelta(days=1)
    while not is_trading_day(candidate.date()):
        candidate += timedelta(days=1)
    return candidate
