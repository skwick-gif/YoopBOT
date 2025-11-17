from typing import Any, Dict, Optional

import pandas as pd

from data_pipeline.data_fetcher import IbkrDataFetcher


def fetch_ibkr_historical(
    symbol: str,
    end_date: str = "",
    duration: str = "1 M",
    bar_size: str = "5 mins",
    what_to_show: str = "TRADES",
    host: str = "127.0.0.1",
    port: int = 7497,
    client_id: int = 1,
    timeout: int = 30,
    contract_params: Optional[Dict[str, Any]] = None,
) -> Optional[pd.DataFrame]:
    """Fetch historical OHLCV bars for a symbol using the modular data fetcher."""

    fetcher = IbkrDataFetcher(host=host, port=port, client_id=client_id)
    if not fetcher.connect():
        print("Failed to connect to IBKR")
        return None

    try:
        df = fetcher.fetch_historical_data(
            symbol,
            end_date,
            duration=duration,
            bar_size=bar_size,
            what_to_show=what_to_show,
            timeout=timeout,
            contract_params=contract_params,
        )
        return df
    finally:
        fetcher.disconnect()
