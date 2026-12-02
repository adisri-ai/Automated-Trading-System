import random

from core.order_state import TERMINAL, OrderTable

STATES = ["ACKED", "PARTIAL", "FILLED", "REJECTED", "CANCELLED", "EXPIRED", "UNKNOWN"]


def random_events(rng, n=40):
    ev = [("ORDER_INTENT", {"cid": "A", "symbol": "X", "token": "1", "side": "BUY", "qty": 75})]
    for _ in range(n):
        k = rng.random()
        if k < 0.15:
            ev.append(("ORDER_ACKED", {"cid": "A", "broker_id": str(rng.randint(1, 9))}))
        elif k < 0.85:
            ev.append(("ORDER_STATUS", {"cid": "A", "state": rng.choice(STATES), "filled_qty": rng.randint(0, 75),
                                         "avg_paise": rng.randint(0, 20000)}))
        elif k < 0.92:
            ev.append(("ORDER_CANCEL_REQ", {"cid": "A"}))
        else:
            ev.append(("ORDER_APPLIED", {"cid": "A"}))
    return ev


def test_terminal_state_is_absorbing_and_fill_count_never_regresses():
    for seed in range(300):
        rng = random.Random(seed)
        t = OrderTable()
        terminal_seen = None
        last_filled = 0
        for et, d in random_events(rng):
            t.apply(et, d)
            o = t.get("A")
            if terminal_seen:
                assert (o.state, o.filled_qty, o.avg_paise) == terminal_seen, f"seed {seed}: terminal order mutated"
            elif o.state in TERMINAL:
                terminal_seen = (o.state, o.filled_qty, o.avg_paise)
            assert o.filled_qty >= last_filled
            last_filled = o.filled_qty
            assert not (o.applied and not o.terminal)


def test_replay_from_serialized_snapshot_is_equivalent_to_live_application():
    """Recovery == snapshot + replay of the tail.  For ANY split point the result must equal the live result."""
    for seed in range(200):
        rng = random.Random(1000 + seed)
        ev = random_events(rng)
        live = OrderTable()
        for et, d in ev:
            live.apply(et, d)
        cut = rng.randint(1, len(ev))
        a = OrderTable()
        for et, d in ev[:cut]:
            a.apply(et, d)
        b = OrderTable.from_dict(a.to_dict())              # "snapshot"
        for et, d in ev[cut:]:                             # "journal tail"
            b.apply(et, d)
        assert b.to_dict() == live.to_dict(), f"seed {seed} cut {cut}"


def test_replaying_events_twice_is_idempotent_for_intent_and_applied():
    t = OrderTable()
    ev = [("ORDER_INTENT", {"cid": "A", "symbol": "X", "token": "1", "side": "SELL", "qty": 75}),
          ("ORDER_ACKED", {"cid": "A", "broker_id": "9"}),
          ("ORDER_STATUS", {"cid": "A", "state": "FILLED", "filled_qty": 75, "avg_paise": 10000}),
          ("ORDER_APPLIED", {"cid": "A"})]
    for et, d in ev:
        t.apply(et, d)
    once = t.to_dict()
    for et, d in ev:
        t.apply(et, d)
    assert t.to_dict() == once
