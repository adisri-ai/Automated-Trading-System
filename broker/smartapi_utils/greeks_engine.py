
# greeks_engine.py
import json
import os
import tempfile
import time

import requests

from config.settings import (
    CURRENT_MONTH_EXPIRY,
    NEXT_MONTH_EXPIRY,
    FAR_MONTH_EXPIRY
)
from utils.logger import logger


class GreeksEngine:

    MASTER_URL = (
        "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
    )
    CACHE_DIR = os.environ.get("TS_CACHE_DIR", "cache")

    def __init__(self, broker, ltp_source=None):
        """ltp_source: optional callable(token) -> LTP in paise (int) or None, e.g. the websocket mailbox's
        fresh_ltp_paise.  Used before falling back to a REST call."""
        self.broker = broker
        self.ltp_source = ltp_source
        self._token_index = {}          # (NFO symbol) -> token   O(1) lookup, built once
        self._master_raw = None
        self._master_df = None
        self.load_master_contract()

    # ------------------------------------------------------------------ master contract
    @property
    def master_df(self):
        """Kept for backwards compatibility.  Built lazily - nothing on the hot path touches it any more."""
        if self._master_df is None:
            import pandas as pd
            self._master_df = pd.DataFrame(self._master_raw or [])
        return self._master_df

    def _cache_path(self):
        day = time.strftime("%Y%m%d", time.gmtime(time.time() + 5.5 * 3600))     # IST date
        return os.path.join(self.CACHE_DIR, f"OpenAPIScripMaster-{day}.json")

    def load_master_contract(self):
        """Download (with a timeout) once per day, cache atomically on disk, and index it.

        Why it matters for crash recovery: after a 09:20 crash the restart would otherwise re-download ~30 MB and
        build a 150k-row DataFrame before the first tick can be acted on."""
        path = self._cache_path()
        data = None
        if os.path.exists(path):
            try:
                with open(path, "rb") as f:
                    data = json.load(f)
                logger.info("Master contract loaded from today's cache")
            except (OSError, ValueError):
                data = None
        if data is None:
            try:
                response = requests.get(self.MASTER_URL, timeout=30)
                response.raise_for_status()
                data = response.json()
                os.makedirs(self.CACHE_DIR, exist_ok=True)
                fd, tmp = tempfile.mkstemp(dir=self.CACHE_DIR, suffix=".tmp")
                with os.fdopen(fd, "wb") as f:
                    f.write(response.content)
                os.replace(tmp, path)                           # atomic: no half-written cache file
            except Exception as e:
                logger.error(f"Master contract download failed: {e}")
                stale = sorted(p for p in os.listdir(self.CACHE_DIR)) if os.path.isdir(self.CACHE_DIR) else []
                if not stale:
                    raise
                path = os.path.join(self.CACHE_DIR, stale[-1])
                logger.warning(f"Using STALE master contract {path}")
                with open(path, "rb") as f:
                    data = json.load(f)
        self._master_raw = data
        index = {}
        for row in data:
            if row.get("exch_seg") == "NFO":
                index.setdefault(row["symbol"], str(row["token"]))   # first match wins (as the original iloc[0])
        self._token_index = index

    def get_current_expiry(self):

        return CURRENT_MONTH_EXPIRY

    def get_next_expiry(self):

        return NEXT_MONTH_EXPIRY

    def get_far_expiry(self):

        return FAR_MONTH_EXPIRY

    def get_expiry_by_type(
        self,
        expiry_type
    ):

        if expiry_type == "CURRENT":
            return self.get_current_expiry()

        if expiry_type == "NEXT":
            return self.get_next_expiry()

        if expiry_type == "FAR":
            return self.get_far_expiry()

        raise ValueError(
            f"Invalid expiry type: {expiry_type}"
        )

    def get_token_from_symbol(
        self,
        symbol
    ):
        # O(1) dict lookup. The original ran two boolean-mask comparisons over the whole ~150k-row DataFrame for
        # EVERY option of EVERY chain request (O(options x contracts)) on the decision path.
        return self._token_index.get(symbol)

    def get_ltp(
        self,
        symbol,
        token
    ):
        """LTP in rupees, or None if unavailable.

        The original returned 0 for "no data" and None on error.  A 0 is indistinguishable from a real price and
        would make a short position look like a 100% winner to any PnL rule - callers must now handle None."""
        if self.ltp_source is not None:
            paise = self.ltp_source(str(token))
            if paise is not None:
                return paise / 100
        try:
            response = self.broker.ltpData(
                exchange="NFO",
                tradingsymbol=symbol,
                symboltoken=token
            )
            if response and response.get("data"):
                return float(response["data"]["ltp"])
        except Exception as e:
            logger.error(f"Error while fetching ltp for {symbol}: {e}")
        return None

    def get_option_chain(
        self,
        underlying="NIFTY",
        expiry_type=None
    ):

        expiry = None

        if expiry_type is not None:

            expiry = self.get_expiry_by_type(
                expiry_type
            )
        greek_params = {
            "name" : underlying,
            "expirydate" : expiry
        }
        response = self.broker.optionGreek(
            greek_params
        )

        if (
            not response
            or not response.get("status")
            or "data" not in response
        ):
            logger.error(f"Got null response while fetching option greeks: {response}")
            return []
        chain = []

        for option in response["data"]:

            try:

                strike = int(
                    float(
                        option["strikePrice"]
                    )
                )

                symbol = (
                    f"{option['name']}"
                    f"{option['expiry'][:-4]}"
                    f"{option['expiry'][-2:]}"
                    f"{strike}"
                    f"{option['optionType']}"
                )

                token = self.get_token_from_symbol(
                    symbol
                )

                if token is None:
                    continue

                transformed = {

                    "symbol": symbol,

                    "token": token,

                    "expiry": option[
                        "expiry"
                    ],

                    "strike": strike,

                    "option_type": option[
                        "optionType"
                    ],

                    "delta": abs(
                        float(
                            option["delta"]
                        )
                    ),

                    "gamma": float(
                        option["gamma"]
                    ),

                    "theta": float(
                        option["theta"]
                    ),

                    "vega": float(
                        option["vega"]
                    ),

                    "iv": float(
                        option[
                            "impliedVolatility"
                        ]
                    ),

                    "volume": float(
                        option.get(
                            "tradeVolume",
                            0
                        )
                    )
                }

                chain.append(
                    transformed
                )

            except Exception as e:
                logger.warning(f"Option parse failed : {e}")
                continue

        return chain