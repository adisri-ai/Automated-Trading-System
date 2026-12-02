import os
import sys
import types

os.environ.setdefault("TS_LOG_CONSOLE", "0")
os.environ.setdefault("TS_LOG_DIR", os.path.join(os.environ.get("TMPDIR", "/tmp"), "ts_test_logs"))

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

# config/settings.py is intentionally not in the public repo (it holds credentials).
# Provide a stand-in so modules that import it can be exercised in tests.
if "config.settings" not in sys.modules:
    cfg = types.ModuleType("config")
    settings = types.ModuleType("config.settings")
    settings.POSITIONS_FILE = os.path.join(os.environ.get("TMPDIR", "/tmp"), "ts_test_positions.json")
    settings.MAX_RETRY = 3
    settings.API_KEY = "k"; settings.CLIENT_CODE = "C1"; settings.PASSWORD = "p"; settings.TOTP_SECRET = "JBSWY3DPEHPK3PXP"
    settings.CURRENT_MONTH_EXPIRY = "28NOV2024"; settings.NEXT_MONTH_EXPIRY = "26DEC2024"; settings.FAR_MONTH_EXPIRY = "30JAN2025"
    cfg.settings = settings
    sys.modules["config"] = cfg
    sys.modules["config.settings"] = settings
