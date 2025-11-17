class IBKRError(Exception):
    """Base exception for IBKR bridge errors."""


class ConnectionError(IBKRError):
    pass


class DataTimeoutError(IBKRError):
    pass
