from broker.broker_adapter import BrokerAdapter


class SmartAPIAdapter(BrokerAdapter):
    def __init__(self, order_manager, websocket_manager, fund_manager, greek_engine, holdings_manager, client,
                 engine=None, journal=None, repository=None, gateway=None):
        self.order_manager = order_manager
        self.websocket_manager = websocket_manager
        self.fund_manager = fund_manager
        self.greek_engine = greek_engine
        self.holdings_manager = holdings_manager
        self.client = client
        self.engine = engine
        self.journal = journal
        self.repository = repository
        self.gateway = gateway

    # ---- lifecycle
    def login(self):
        return self.client.login()

    def initialize(self):
        """Non-blocking: starts the websocket supervisor (the original connect() blocked forever)."""
        return self.websocket_manager.connect()

    connect = initialize

    def add_strategy(self, strategy):
        """TradingSystem called this but the adapter did not define it.  Wires the single-writer engine and the
        order manager's callbacks to the strategy."""
        if self.engine is not None:
            self.engine.strategy = strategy
        self.order_manager.strategy = strategy

    # ---- trading
    def buy(self, *args, **kwargs):
        return self.order_manager.buy(*args, **kwargs)

    def sell(self, *args, **kwargs):
        return self.order_manager.sell(*args, **kwargs)

    def wait_for_orders(self, *args, **kwargs):
        return self.order_manager.wait_for_orders(*args, **kwargs)

    # ---- market data
    def get_ltp(self, *args, **kwargs):
        return self.greek_engine.get_ltp(*args, **kwargs)

    def get_option_chain(self, *args, **kwargs):
        return self.greek_engine.get_option_chain(*args, **kwargs)

    def subscribe_token(self, token, *args, **kwargs):
        return self.websocket_manager.subscribe_token(token, *args, **kwargs)

    def ltpData(self, exchange, tradingsymbol, symboltoken):
        """Compatibility for selectors that call broker.ltpData(...) on the adapter (DeltaSelector does)."""
        if self.gateway is not None:
            return self.gateway.ltp(exchange, tradingsymbol, symboltoken)
        return self.client.smart.ltpData(exchange=exchange, tradingsymbol=tradingsymbol, symboltoken=symboltoken)

    def terminateSession(self, *_ignored):
        # the original runtime manager passed the literal string "CLIENT_CODE"; the client remembers the real one
        return self.client.terminateSession()
