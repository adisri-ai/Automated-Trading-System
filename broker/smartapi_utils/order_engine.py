from utils.logger import logger


class SmartApiOrders:
    """Thin holder of the SmartConnect client used for order calls.

    The original place_order() retried placeOrder() up to MAX_RETRY times on ANY exception.  placeOrder is not
    idempotent: if the broker accepted the order but the HTTP response was lost (timeout), the retry created a
    DUPLICATE live order.  Retrying/reconciling is now the OrderManager's job (client-order-tag + order-book check);
    this method makes exactly one attempt and lets the exception propagate."""

    def __init__(self, smart_api):
        self.smart_api = smart_api

    def place_order(self, params):
        order_id = self.smart_api.placeOrder(params)          # single attempt; exceptions propagate
        logger.info(f"Order placed: {order_id}")
        return order_id
