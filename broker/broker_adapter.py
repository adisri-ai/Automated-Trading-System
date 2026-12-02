from abc import ABC, abstractmethod


class BrokerAdapter(ABC):
    # NOTE: the original file had mixed 3/4-space indentation on its first method (IndentationError on import)
    # and `initialize()` without `self`.

    @abstractmethod
    def initialize(self):
        pass

    @abstractmethod
    def login(self):
        pass

    @abstractmethod
    def buy(self, *args, **kwargs):
        pass

    @abstractmethod
    def sell(self, *args, **kwargs):
        pass

    @abstractmethod
    def get_ltp(self, *args, **kwargs):
        pass

    @abstractmethod
    def get_option_chain(self, *args, **kwargs):
        pass

    @abstractmethod
    def terminateSession(self):
        pass
