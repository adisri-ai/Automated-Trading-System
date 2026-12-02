"""
Connection reuse for the SmartAPI SDK.

Finding (SmartApi 1.5.5, smartConnect.py): __init__ builds a pooled `self.reqsession`, but `_request()` calls the
MODULE-LEVEL `requests.request(...)`, so that session is never used.  Every REST call - placeOrder included - therefore
pays DNS + TCP handshake + TLS handshake before the first byte of the order is sent (>= 2-3 round trips).

install_keepalive() points the SDK module's `requests` name at a shim whose `.request` is a pooled Session, so
connections stay open across calls.  Everything else on the shim (requests.get, requests.packages, ...) is forwarded
untouched.  Idle connections are closed by load balancers after a while, so call BrokerGateway.start_keepalive() to
keep one warm during market hours.

Thread-safety note: requests.Session is not formally documented as thread-safe; its urllib3 connection pool is.  This
system issues REST calls from at most three threads (engine, order tracker, post-trade refresh) and only uses the
Session for plain request/response calls (no shared cookies are relied on), which is a widely used pattern.
"""
import logging

log = logging.getLogger("TRADING_SYSTEM.http")


def install_keepalive(pool_connections: int = 4, pool_maxsize: int = 8, module=None):
    import requests
    from requests.adapters import HTTPAdapter

    if module is None:
        import SmartApi.smartConnect as module              # noqa: lazy so tests run without the SDK installed
    if getattr(module, "_ts_keepalive_installed", False):
        return module.requests._ts_session
    session = requests.Session()
    adapter = HTTPAdapter(pool_connections=pool_connections, pool_maxsize=pool_maxsize, max_retries=0)
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    class _Shim:
        _ts_session = session

        def __getattr__(self, name):
            return getattr(requests, name)

    shim = _Shim()
    shim.request = session.request
    module.requests = shim
    module._ts_keepalive_installed = True
    log.info("SmartAPI HTTP keep-alive installed (pool_maxsize=%d)", pool_maxsize)
    return session
