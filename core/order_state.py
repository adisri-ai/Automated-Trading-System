"""
Order lifecycle as an explicit, replayable state machine.

    INTENT ──► ACKED ──► PARTIAL ──► FILLED
       │         │          │
       │         ├──────────┴──► CANCELLED / EXPIRED / REJECTED
       └──► UNKNOWN (we may have sent it; outcome not yet confirmed) ──► any of the above

Rules enforced here (and nowhere else):
  * terminal states are absorbing - a late/duplicate broker status can never resurrect an order
  * state never regresses (ACKED cannot follow PARTIAL; a lower fill count is ignored)
  * `apply()` is a pure function of (table, event): the live system and WAL replay call the SAME code,
    so "state after recovery" == "state before the crash" by construction.
"""
import time
from dataclasses import asdict, dataclass, field
from typing import Dict, Optional

TERMINAL = frozenset({"FILLED", "REJECTED", "CANCELLED", "EXPIRED"})
LIVE = frozenset({"INTENT", "UNKNOWN", "ACKED", "PARTIAL"})
_RANK = {"INTENT": 0, "UNKNOWN": 1, "ACKED": 2, "PARTIAL": 3,
         "FILLED": 4, "REJECTED": 4, "CANCELLED": 4, "EXPIRED": 4}


@dataclass
class Order:
    cid: str                      # client order id; also sent to the broker as `ordertag`
    symbol: str
    token: str
    side: str                     # BUY / SELL
    qty: int
    state: str = "INTENT"
    limit_paise: int = 0
    broker_id: Optional[str] = None
    filled_qty: int = 0
    avg_paise: int = 0
    created_ns: int = field(default_factory=time.time_ns)
    updated_ns: int = field(default_factory=time.time_ns)
    cancel_requested_ns: int = 0
    applied: bool = False         # strategy has consumed the terminal outcome (exactly-once delivery flag)
    reason: str = ""

    @property
    def terminal(self) -> bool:
        return self.state in TERMINAL

    @property
    def tag(self) -> str:
        return self.cid


class OrderTable:
    """Not thread-safe by itself: the OrderManager guards it with its lock."""

    def __init__(self):
        self.orders: Dict[str, Order] = {}

    def get(self, cid: str) -> Optional[Order]:
        return self.orders.get(cid)

    def occupying(self):
        """Orders that still block the next order: live, or finished but not yet delivered to the strategy."""
        return [o for o in self.orders.values() if (not o.terminal) or (not o.applied)]

    def live(self):
        return [o for o in self.orders.values() if o.state in LIVE]

    def apply(self, etype: str, d: dict) -> bool:
        """Apply one journal event. Returns True if the table changed."""
        if etype == "ORDER_INTENT":
            if d["cid"] in self.orders:
                return False                                  # idempotent replay
            self.orders[d["cid"]] = Order(
                cid=d["cid"], symbol=d["symbol"], token=str(d["token"]), side=d["side"], qty=int(d["qty"]),
                limit_paise=int(d.get("limit_paise", 0)), created_ns=d.get("ts", 0),
                updated_ns=d.get("ts", 0))
            return True
        o = self.orders.get(d.get("cid"))
        if o is None:
            return False
        ts = d.get("ts", 0)                                   # never read the wall clock here: apply() must be pure
        if etype == "ORDER_ACKED":
            if o.terminal or o.state in ("ACKED", "PARTIAL"):
                if not o.broker_id:
                    o.broker_id = d["broker_id"]
                return False
            o.state, o.broker_id, o.updated_ns = "ACKED", d["broker_id"], ts
            if d.get("limit_paise"):
                o.limit_paise = int(d["limit_paise"])
            return True
        if etype == "ORDER_STATUS":
            new = d["state"]
            if o.terminal:
                return False                                  # absorbing
            if new == "UNKNOWN" and _RANK[o.state] >= _RANK["ACKED"]:
                return False                                  # never regress
            if new == "ACKED" and o.state in ("ACKED", "PARTIAL"):
                return False
            filled = int(d.get("filled_qty", o.filled_qty))
            if new == "PARTIAL" and filled <= o.filled_qty and o.state == "PARTIAL":
                return False
            if d.get("broker_id") and not o.broker_id:
                o.broker_id = d["broker_id"]
            o.state = new
            o.filled_qty = max(o.filled_qty, filled)
            if d.get("avg_paise"):
                o.avg_paise = int(d["avg_paise"])
            if d.get("reason"):
                o.reason = d["reason"]
            o.updated_ns = ts
            return True
        if etype == "ORDER_CANCEL_REQ":
            if not o.cancel_requested_ns:
                o.cancel_requested_ns = ts
                return True
            return False
        if etype == "ORDER_APPLIED":
            if o.terminal and not o.applied:
                o.applied = True
                return True
            return False
        return False

    def to_dict(self) -> dict:
        return {cid: asdict(o) for cid, o in self.orders.items()}

    @classmethod
    def from_dict(cls, d: Optional[dict]) -> "OrderTable":
        t = cls()
        for cid, od in (d or {}).items():
            t.orders[cid] = Order(**od)
        return t
