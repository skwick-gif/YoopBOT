import time
from typing import Any, Dict, Optional, Tuple

from data_pipeline.data_fetcher import IbkrDataFetcher


_FETCHERS: Dict[Tuple[str, int, int], IbkrDataFetcher] = {}


def _get_fetcher(host: str, port: int, client_id: int) -> IbkrDataFetcher:
    key = (host, port, client_id)
    fetcher = _FETCHERS.get(key)
    if fetcher is None:
        fetcher = IbkrDataFetcher(host=host, port=port, client_id=client_id)
        _FETCHERS[key] = fetcher
    if not fetcher.is_connected():
        fetcher.connect()
    return fetcher


def start_live_stream(
    symbol: str,
    req_id: int = 2000,
    host: str = "127.0.0.1",
    port: int = 7497,
    client_id: int = 1,
    market_data_type: Optional[int] = None,
    snapshot: bool = False,
    contract_params: Optional[Dict[str, Any]] = None,
) -> int:
    """Start a market data stream using the modular fetcher façade."""

    fetcher = _get_fetcher(host, port, client_id)
    fetcher.start_live_stream(
        symbol,
        req_id=req_id,
        market_data_type=market_data_type,
        snapshot=snapshot,
        contract_params=contract_params,
    )
    return req_id


def stop_live_stream(
    req_id: int,
    host: str = "127.0.0.1",
    port: int = 7497,
    client_id: int = 1,
    disconnect: bool = False,
) -> None:
    """Cancel a market data stream and optionally disconnect the underlying client."""

    fetcher = _FETCHERS.get((host, port, client_id))
    if not fetcher:
        return

    fetcher.stop_live_stream(req_id)

    if disconnect:
        fetcher.disconnect()
        _FETCHERS.pop((host, port, client_id), None)


def get_live_data(
    host: str = "127.0.0.1",
    port: int = 7497,
    client_id: int = 1,
    timeout: float = 1.0,
) -> Optional[str]:
    """Return the next live data message, polling until timeout if necessary."""

    fetcher = _FETCHERS.get((host, port, client_id))
    if not fetcher:
        return None

    deadline = time.time() + max(timeout, 0.0)
    while time.time() < deadline:
        msg = fetcher.get_live_data()
        if msg:
            return msg
        time.sleep(0.05)

    return fetcher.get_live_data()
