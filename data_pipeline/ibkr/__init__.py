"""IBKR integration utilities built on top of the modular client/fetcher stack."""

from .bridge import get_connector, start_jvm, stop_jvm
from .client import IbkrClient
from .fetchers.base import AssetFetcherBase
from .fetchers.equities import EquitiesFetcher
from .fetchers.forex import ForexFetcher
from .fetchers.futures import FuturesFetcher
from .fetchers.options import OptionsFetcher
from data_pipeline.data_fetcher import IbkrDataFetcher, fetch_ibkr_data
from .historical_fetcher import fetch_ibkr_historical
from .live_fetcher import get_live_data, start_live_stream, stop_live_stream

__all__ = [
    "start_jvm",
    "stop_jvm",
    "get_connector",
    "IbkrClient",
    "AssetFetcherBase",
    "EquitiesFetcher",
    "ForexFetcher",
    "FuturesFetcher",
    "OptionsFetcher",
    "IbkrDataFetcher",
    "fetch_ibkr_data",
    "fetch_ibkr_historical",
    "start_live_stream",
    "stop_live_stream",
    "get_live_data",
]
