import os

from broker.factory.broker_factory import BrokerFactory
from broker.smartapi_adapter import SmartAPIAdapter
from broker.smartapi_utils.fast_http import install_keepalive
from broker.smartapi_utils.fund_manager import FundManager
from broker.smartapi_utils.gateway import BrokerGateway
from broker.smartapi_utils.greeks_engine import GreeksEngine
from broker.smartapi_utils.holdings_manager import HoldingsManager
from broker.smartapi_utils.order_engine import SmartApiOrders
from broker.smartapi_utils.order_manager import OrderManager
from broker.smartapi_utils.smartapi_authenticator import SmartApiClient
from broker.smartapi_utils.websocket_manager import WebSocketManager
from core.engine import Engine
from persistence.journal import Journal
from persistence.txt_repository import TxtRepository
from utils.session import market_hours_now, session_deadline_epoch

STATE_DIR = os.environ.get("TS_STATE_DIR", "state")


class SmartApiFactory(BrokerFactory):
    """Builds the broker side and wires the concurrency core:

        websocket thread --> engine.mailbox --> ENGINE THREAD --> strategy
        OrderManager --> journal (WAL) + repository (snapshots) --> recovery

    Fixes vs original: wrong import paths; `client_code="CLIENT_CODE"` placeholder literal; `client.session` was
    always None; the repository was passed to OrderManager as None (so the monitor's `repository.save` would have
    raised AttributeError after the first fill and state was never persisted)."""

    def create_broker(self):
        install_keepalive()          # SDK builds a pooled session but never uses it: every call re-did TCP+TLS
        self.client = SmartApiClient()
        self.smart = self.client.login()

        self.engine = Engine(None, session_deadline_epoch=session_deadline_epoch())   # strategy attached later
        self.journal = Journal(os.path.join(STATE_DIR, "wal"))
        self.repository = TxtRepository()                     # snapshot file (POSITIONS_FILE), crash-atomic
        self.repository.on_durable = self.journal.prune       # WAL segments covered by a durable snapshot are dropped
        self.gateway = BrokerGateway(self.smart)
        self.gateway.start_keepalive(25.0, active=market_hours_now)   # keep one TLS connection warm

        self.holdings_manager = HoldingsManager(self.smart)
        self.holdings_manager.refresh_holdings()
        self.fund_manager = FundManager(self.smart)
        mailbox = self.engine.mailbox
        self.greeks_engine = GreeksEngine(self.smart, ltp_source=lambda t: mailbox.fresh_ltp_paise(t, 1000))

        auth, api_key, client_code, feed = self.client.credentials()
        self.websocket_manager = WebSocketManager(
            auth_token=auth, api_key=api_key, client_code=client_code, feed_token=feed,
            mailbox=mailbox, journal=self.journal, expect_ticks=market_hours_now,
            credentials_provider=self.client.credentials)

        self.order_engine = SmartApiOrders(self.smart)
        self.order_manager = OrderManager(
            self.order_engine, self.repository, self.holdings_manager, self.fund_manager, None,
            journal=self.journal, engine=self.engine, gateway=self.gateway,
            ltp_source=lambda t: mailbox.fresh_ltp_paise(t, 1000))
        return SmartAPIAdapter(self.order_manager, self.websocket_manager, self.fund_manager, self.greeks_engine,
                               self.holdings_manager, self.client, engine=self.engine, journal=self.journal,
                               repository=self.repository, gateway=self.gateway)
