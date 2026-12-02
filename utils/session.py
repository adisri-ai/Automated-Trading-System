"""Session clock helpers.  Computed ONCE; the hot path compares plain integers (the original built
`datetime.now(pytz.timezone(...))` on every single tick)."""
import datetime
import time

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30), "IST")


def now_ist() -> datetime.datetime:
    return datetime.datetime.now(IST)


def session_deadline_epoch(hour: int = 15, minute: int = 18) -> float:
    """Epoch seconds of today's cut-off in IST (15:18 by default, as in the original)."""
    n = now_ist()
    return n.replace(hour=hour, minute=minute, second=0, microsecond=0).timestamp()


def market_hours_now(open_h=9, open_m=15, close_h=15, close_m=30) -> bool:
    n = now_ist()
    if n.weekday() >= 5:
        return False
    t = n.time()
    return datetime.time(open_h, open_m) <= t <= datetime.time(close_h, close_m)
