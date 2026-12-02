from abc import ABC, abstractmethod


class BaseStrategy(ABC):
    """Strategy contract.

    THREADING CONTRACT (new): every method below is invoked on the single ENGINE thread, never concurrently.
    The strategy therefore needs no locks of its own; it must not block for long (a blocking call delays the next
    tick, though never the websocket feed).  serialize() is called on the engine thread, so it always sees a
    consistent state."""

    def initialize(self):
        pass

    def evaluate_tick(self, token, ltp, market_data):
        # (the original base signature `(self, tick, market_data)` did not match how it was actually called)
        pass

    def handle_monthly_rollover(self):
        pass

    def on_order_complete(self, symbol=None, side=None, average_price=None):
        pass

    def on_order_placed(self, symbol=None, side=None, order_id=None):
        pass

    def on_order_failed(self, symbol=None, side=None, order_id=None, status=None, filled_qty=0):
        """NEW. Called once when an order ends REJECTED / CANCELLED / EXPIRED (possibly with a partial fill).
        The original system silently dropped these, leaving strategy state believing an order was still pending."""
        pass

    def restore(self):
        pass

    def serialize(self):
        pass
