import threading

import pyotp
from SmartApi import SmartConnect

import config.settings as cf


class LoginError(RuntimeError):
    pass


class SmartApiClient:
    """SmartAPI session holder.

    Fixed vs original:
      * tokens were written to module-level `global`s, so self.authToken_trading / self.session stayed None and any
        consumer reading `client.session['data']['jwtToken']` raised TypeError.
      * login() returned False on failure and callers went on to use it; it now raises LoginError.
      * login/relogin are serialised so a reconnect-triggered relogin cannot race a manual one.
    """

    def __init__(self, api_key=None, client_code=None, pin=None, totp_secret=None, timeout=None):
        self._api_key = api_key or cf.API_KEY
        self._client_code = client_code or cf.CLIENT_CODE
        self._pin = pin or cf.PASSWORD
        self._totp_secret = totp_secret or cf.TOTP_SECRET
        # SDK default timeout is 7 s; an order call that hangs that long is the dominant tail-latency source.
        self.smart = SmartConnect(api_key=self._api_key, timeout=timeout or getattr(cf, "REQUEST_TIMEOUT", 4))
        self.session = None
        self.authToken_trading = self.feedToken_trading = self.refreshToken_trading = None
        self._lock = threading.Lock()

    def login(self):
        with self._lock:
            totp = pyotp.TOTP(self._totp_secret).now()
            data = self.smart.generateSession(self._client_code, self._pin, totp)
            if not data or not data.get("status"):
                raise LoginError(f"SmartAPI login failed: {(data or {}).get('message')}")
            self.session = data
            self.authToken_trading = data["data"]["jwtToken"]
            self.refreshToken_trading = data["data"]["refreshToken"]
            self.feedToken_trading = self.smart.getfeedToken()
            return self.smart

    relogin = login

    def credentials(self):
        """(auth_token, api_key, client_code, feed_token) - what SmartWebSocketV2 needs."""
        return self.authToken_trading, self._api_key, self._client_code, self.feedToken_trading

    @property
    def client_code(self):
        return self._client_code

    def terminateSession(self):
        self.smart.terminateSession(self._client_code)
