# delta_selector.py
from utils.logger import logger


class DeltaSelector:
    MAX_REST_PROBES = 5      # bound on blocking REST calls made while a tick is being processed

    def __init__(self, broker=None):
        self.broker = broker

    @staticmethod
    def _best_by_target(
        candidates,
        target_delta
    ):

        if not candidates:
            return None

        return min(
            candidates,
            key=lambda x: (
                abs(
                    float(x["delta"])
                    - target_delta
                ),
                -float(x["delta"]),
            )
        )

    @staticmethod
    def select_next_month_buy(
        chain
    ):

        candidates = []

        for option in chain:

            if (
                option["option_type"]
                != "CE"
            ):
                continue

            if (
                option["strike"]
                % 500 != 0
            ):
                continue

            candidates.append(
                option
            )

        return DeltaSelector._best_by_target(
            candidates,
            0.6
        )

    @staticmethod
    def select_current_month_sell(
        chain
    ):

        candidates = []

        for option in chain:

            if (
                option["option_type"]
                != "CE"
            ):
                continue

            if (
                option["strike"]
                % 100 != 0
            ):
                continue

            candidates.append(
                option
            )

        return DeltaSelector._best_by_target(
            candidates,
            0.4
        )

    def select_sell_adjustment_option(
        self,
        chain,
        current_option_price,
        market_data,
        flag = False,
    ):

        candidates = []

        for option in chain:

            if (
                option["option_type"]
                != "CE"
            ):
                continue

            if (
                float(option["delta"])
                < 0.4
            ):
                continue

            candidates.append(
                option
            )

        candidates.sort(
            key=lambda x: (
                abs(
                    float(x["delta"])
                    - 0.4
                ),
                -float(x["delta"]),
            )
        )

        probes = 0
        for option in candidates:

            # 1) websocket price already in memory: zero network latency
            if market_data and market_data.get(str(option["token"])):
                return option

            # 2) bounded REST fallback. The original made one blocking REST call per candidate, sequentially, with
            #    no bound, on the tick path; and evaluated float(None) BEFORE its None check (dead branch + sleep).
            if self.broker is None or probes >= self.MAX_REST_PROBES:
                continue
            probes += 1
            try:
                response = self.broker.ltpData(
                    exchange="NFO",
                    tradingsymbol=option["symbol"],
                    symboltoken=option["token"]
                )
            except Exception as e:
                logger.warning(f"ltpData failed for {option['symbol']}: {e}")
                continue

            data = (response or {}).get("data")
            if not data or data.get("ltp") in (None, ""):
                continue

            return option

        logger.warning("Could not find an option during sell readjustment")

        return None
