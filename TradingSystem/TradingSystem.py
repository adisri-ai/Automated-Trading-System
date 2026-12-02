import threading

from TradingSystem.TradingSystemBase import TradingSystemBase
from persistence.fsutil import FileLock
from core.expiry_manager import ExpiryManager
from core.option_selector.nifty_calendar_delta_selector import NiftyCalendarDeltaSelector
from core.runtime_manager import RuntimeManager
from core.pnl_engine import PnlCalculator
from utils.logger import logger
from strategy.factory.nifty_strategy_factory import NiftyStrategyFactory
from broker.factory.smartapi_factory import SmartApiFactory     # was `broker.factories...` (directory is `factory`)
import os


class TradingSystem(TradingSystemBase):
    __instance = None
    __instance_lock = threading.Lock()
    __PRIVATE_TOKEN = "****"

    def __init__(self, private_token):
        if private_token != TradingSystem.__PRIVATE_TOKEN:
            return
        factory = SmartApiFactory()
        self.broker = factory.create_broker()
        self.txt_repository = factory.repository             # MUST be the instance wired into the OrderManager
        self.option_selector = NiftyCalendarDeltaSelector(self.broker)
        self.pnl_engine = PnlCalculator()
        self.runtime_manager = RuntimeManager(                # original: wrong arg count + `self.boker` typo
            self.broker.websocket_manager, self.txt_repository, None, self.broker,
            engine=self.broker.engine, order_manager=self.broker.order_manager, journal=self.broker.journal)
        self.expiry_manager = ExpiryManager()
        self.logger = logger
        self._instance_lock = None

    @staticmethod
    def check_single_instance():
        return TradingSystem.__instance is None

    @staticmethod
    def get_instance():
        # double-checked locking: two threads (e.g. two Streamlit sessions) could otherwise both construct one
        if TradingSystem.__instance is None:
            with TradingSystem.__instance_lock:
                if TradingSystem.__instance is None:
                    TradingSystem.__instance = TradingSystem(TradingSystem.__PRIVATE_TOKEN)
        return TradingSystem.__instance

    def initialize_trading_system(self):
        # Process-level guarantee: the kernel drops this flock automatically if we die, even on kill -9.
        state_dir = os.environ.get("TS_STATE_DIR", "state")
        lock = FileLock(os.path.join(state_dir, "trading.lock"))
        if not lock.acquire():
            raise RuntimeError("another trading process already holds state/trading.lock - refusing to start a second one")
        self._instance_lock = lock
        self.runtime_manager.instance_lock = lock

        factory = NiftyStrategyFactory()
        self.strategy = factory.create_strategy(broker=self.broker, repository=self.txt_repository,
                                                option_selector=self.option_selector,
                                                runtime_manager=self.runtime_manager,
                                                expiry_manager=self.expiry_manager,
                                                pnl_engine=self.pnl_engine)
        self.broker.add_strategy(self.strategy)
        self.runtime_manager.strategy = self.strategy

    def run_trading_system(self, STOP_EVENT: threading.Event):
        engine = self.broker.engine
        reason = "unexpected exit"
        try:
            self.strategy.initialize()                        # strategy restores its own state first ...
            report = self.runtime_manager.start()             # ... then recovery reconciles with the broker, then feed starts
            self.logger.info(f"startup recovery report: {report}")
            # Event.wait() sleeps in the kernel.  The original `while not STOP_EVENT.is_set():` loop had no sleep:
            # it spun a core at 100% and, under the GIL, stole time from the very threads doing the trading work.
            while True:
                if STOP_EVENT.wait(0.5):
                    reason = "manual stop"
                    break
                if engine.session_over.is_set():
                    reason = "session over (15:18)"
                    break
                if not self.runtime_manager.watchdog_ok():
                    reason = "engine thread died"
                    break
        except KeyboardInterrupt:
            reason = "keyboard interrupt"
        except Exception as e:
            self.logger.error(f"Fatal runtime error: {e}", exc_info=True)
            reason = f"fatal error: {e}"
        finally:
            self.runtime_manager.shutdown(reason)             # idempotent; never sys.exit()

    def shutdown_trading_system(self):
        return self.runtime_manager.shutdown("requested")
