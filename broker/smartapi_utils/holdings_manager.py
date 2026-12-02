import threading

from utils.logger import logger


class HoldingsManager:
    """Cache of open NFO positions.

    Concurrency: copy-on-write.  A refresh builds a brand-new list and publishes it with ONE reference assignment,
    so readers (any thread) always see a complete, internally consistent snapshot - never the half-filled list the
    original produced by `self.cached_holdings = list()` followed by appends.  Refreshes are serialised so two
    concurrent refreshes cannot publish out of order (older data overwriting newer)."""

    def __init__(self, broker):
        self.broker = broker
        self._refresh_lock = threading.Lock()
        self._cached = ()                       # immutable tuple of position dicts

    @property
    def cached_holdings(self):                  # backwards-compatible attribute (read-only snapshot)
        return list(self._cached)

    def refresh_holdings(self):
        with self._refresh_lock:
            try:
                positions = self.broker.position()          # network call: no reader-visible lock is held
                fresh = []
                if positions and positions.get("data"):
                    for position in positions["data"]:
                        if position.get("exchange") != "NFO":
                            continue
                        try:
                            net_qty = float(position.get("netqty", 0))
                        except (TypeError, ValueError):
                            net_qty = 0
                        if net_qty != 0:
                            fresh.append(position)
                self._cached = tuple(fresh)                 # single atomic publish
                logger.info(f"Positions refreshed: {len(fresh)} open NFO position(s)")
                return True
            except Exception as e:
                logger.error(f"Positions refresh failed: {e}")
                return False                                # keep the previous good snapshot

    refresh_positions = refresh_holdings                    # OrderManager's original timeout path called this (it did not exist)

    def get_position(self, symbol):
        for p in self._cached:
            if p.get("tradingsymbol") == symbol:
                return p
        return None

    def has_holding(self, symbol):
        # Original: `symbol in self.cached_holdings` compared a str with a list of dicts -> always False.
        return self.get_position(symbol) is not None

    def net_qty(self, symbol) -> float:
        p = self.get_position(symbol)
        try:
            return float(p.get("netqty", 0)) if p else 0.0
        except (TypeError, ValueError):
            return 0.0
