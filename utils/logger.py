"""
Diagnostic logging for the trading system.

Two different records exist on purpose:

    utils.logger  (this file)   human-readable diagnostics.  Best-effort, lossy under extreme load.
    persistence.journal         authoritative machine-readable event log.  Durable, ordered, replayable.

Recovery NEVER depends on this file; it only helps a person understand what happened.

Hot-path properties
-------------------
* logger.info()/error() only does `queue.put_nowait` (microseconds).  Formatting, file I/O, rotation and
  the Streamlit buffer run on a separate listener thread - a slow disk cannot stall a tick.
* If the queue is full the record is dropped (and counted) instead of blocking the caller.
* Secrets are redacted before they reach any sink.  The SmartAPI SDK logs full request headers
  (Authorization: Bearer <JWT>, X-PrivateKey, ...) on errors; the same filter is attached to the SDK's logger.
"""
import atexit
import logging
import logging.handlers
import os
import queue
import re
import sys

from utils.streamlit_logger import BufferHandler

LOG_DIR = os.environ.get("TS_LOG_DIR", "logs")
_FMT = "%(asctime)s.%(msecs)03d - %(levelname)s - [%(threadName)s] - %(message)s"
_DATEFMT = "%Y-%m-%d %H:%M:%S"

_PATTERNS = [
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9\-._~+/]+=*"), r"\1***"),
    (re.compile(r"eyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]*"), "***JWT***"),
    (re.compile(r"""(?i)(['"]?(?:x-feed-token|x-privatekey|x-api-key|authorization|password|pin|totp|jwttoken|"""
                r"""refreshtoken|feedtoken|api_key|secret)['"]?\s*[:=]\s*['"]?)[^'",}\s]+"""), r"\1***"),
]


class Redactor(logging.Filter):
    def filter(self, record):
        try:
            msg = record.getMessage()
        except Exception:
            return True
        for rx, repl in _PATTERNS:
            msg = rx.sub(repl, msg)
        record.msg, record.args = msg, None
        return True


class NonBlockingQueueHandler(logging.handlers.QueueHandler):
    dropped = 0

    def enqueue(self, record):
        try:
            self.queue.put_nowait(record)
        except queue.Full:
            NonBlockingQueueHandler.dropped += 1


_listener = None


def setup_logging(level=logging.INFO):
    global _listener
    log = logging.getLogger("TRADING_SYSTEM")
    if _listener is not None:                      # idempotent: Streamlit re-imports modules on every rerun
        return log
    log.setLevel(level)
    log.propagate = False

    fmt = logging.Formatter(_FMT, _DATEFMT)
    sinks = []
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        fh = logging.handlers.RotatingFileHandler(os.path.join(LOG_DIR, "trading.log"),
                                                  maxBytes=20 * 1024 * 1024, backupCount=10, encoding="utf-8")
        sinks.append(fh)
    except OSError as e:                           # logging must never be the reason we cannot start
        print(f"file logging disabled: {e}", file=sys.stderr)
    if os.environ.get("TS_LOG_CONSOLE", "1") != "0":
        sinks.append(logging.StreamHandler())
    sinks.append(BufferHandler())
    for h in sinks:
        h.setFormatter(fmt)

    q = queue.Queue(maxsize=20000)
    qh = NonBlockingQueueHandler(q)
    qh.addFilter(Redactor())
    log.addHandler(qh)

    _listener = logging.handlers.QueueListener(q, *sinks, respect_handler_level=True)
    _listener.start()
    atexit.register(shutdown_logging)

    # Scrub the SDK's own logger (logzero) - it prints request headers incl. the bearer token on failures.
    logging.getLogger("logzero_default").addFilter(Redactor())
    return log


def shutdown_logging():
    global _listener
    if _listener is not None:
        try:
            _listener.stop()                       # flushes everything still queued
        finally:
            _listener = None


logger = setup_logging()
