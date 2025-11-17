from __future__ import annotations

import time
from typing import Any, Dict, Optional

import jpype
import pandas as pd


class IbkrDataFetcher:
    """Facade coordinating the shared IBKR client and specialized fetchers."""

    def __init__(self, host: str = "127.0.0.1", port: int = 7497, client_id: int = 1):
        print("[DEBUG] IbkrDataFetcher.__init__ started")
        from data_pipeline.ibkr.client import IbkrClient
        print("[DEBUG] IbkrClient import OK")
        from data_pipeline.ibkr.fetchers.equities import EquitiesFetcher
        print("[DEBUG] EquitiesFetcher import OK")
        from data_pipeline.ibkr.fetchers.forex import ForexFetcher
        print("[DEBUG] ForexFetcher import OK")
        from data_pipeline.ibkr.fetchers.futures import FuturesFetcher
        print("[DEBUG] FuturesFetcher import OK")
        from data_pipeline.ibkr.fetchers.options import OptionsFetcher
        print("[DEBUG] OptionsFetcher import OK")
        self.client = IbkrClient(host, port, client_id)
        print("[DEBUG] IbkrClient instance created")
        self.equities = EquitiesFetcher(self.client)
        print("[DEBUG] EquitiesFetcher instance created")
        self.forex = ForexFetcher(self.client)
        print("[DEBUG] ForexFetcher instance created")
        self.futures = FuturesFetcher(self.client)
        print("[DEBUG] FuturesFetcher instance created")
        self.options = OptionsFetcher(self.client)
        print("[DEBUG] OptionsFetcher instance created")
        self._last_account_req_id: Optional[int] = None
        print("[DEBUG] IbkrDataFetcher.__init__ finished")

    def start_jvm(self) -> None:
        print("[DEBUG] IbkrDataFetcher.start_jvm called")
        from data_pipeline.ibkr.bridge import start_jvm
        if not jpype.isJVMStarted():
            print("[DEBUG] JVM not started, calling start_jvm()...")
            start_jvm()
            print("[DEBUG] JVM started for IBKR connection (via bridge)")
        else:
            print("[DEBUG] JVM already started")

    def connect(self) -> bool:
        print("[DEBUG] IbkrDataFetcher.connect called")
        result = self.client.connect()
        print(f"[DEBUG] self.client.connect() returned: {result}")
        if result:
            print(f"Successfully connected to IBKR at {self.client.host}:{self.client.port}")
            return True
        print("Failed to connect to IBKR")
        return False

    def disconnect(self) -> None:
        was_connected = self.client.is_connected()
        self.client.disconnect()
        if was_connected:
            print("Disconnected from IBKR")

    def is_connected(self) -> bool:
        return self.client.is_connected()

    def request_account_summary(self, req_id: int = 9001) -> None:
        if not self.is_connected():
            print("Not connected to IBKR")
            return
        try:
            self.client.drain_data_queue()
            self.client.request_account_summary(req_id, "All", "$LEDGER")
            self._last_account_req_id = req_id
            print(f"Requested account summary with req_id {req_id}")
        except Exception as exc:
            print(f"Error requesting account summary: {exc}")

    def get_account_data(self, timeout: int = 10) -> Dict[str, Any]:
        if not self.is_connected():
            print("Not connected to IBKR")
            return {}
        account_data: Dict[str, Any] = {}
        start_time = time.time()
        while time.time() - start_time < timeout:
            if self.client.has_data():
                message = self.client.get_next_data()
                if not message:
                    continue
                print(f"[DEBUG] from queue: {message}")
                parts = message.split(",")
                if parts[0] == "ACCOUNT_SUMMARY" and len(parts) >= 6:
                    tag, value, currency = parts[3], parts[4], parts[5]
                    print(f"[DEBUG] ACCOUNT_SUMMARY: tag={tag}, value={value}, currency={currency}")
                    account_data[tag] = (value, currency)
                elif parts[0] == "ACCOUNT_SUMMARY_END":
                    print("[DEBUG] Account summary collection complete")
                    break
                elif parts[0].startswith("IB_ERROR"):
                    print(f"[DEBUG] Received IB_ERROR: {message}")
                else:
                    print(f"[DEBUG] Unhandled queue message: {message}")
            time.sleep(0.1)

        if self._last_account_req_id is not None:
            try:
                self.client.cancel_account_summary(self._last_account_req_id)
            finally:
                self._last_account_req_id = None

        self.client.drain_data_queue()
        return account_data

    def fetch_historical_data(
        self,
        symbol: str,
        end_date: str,
        duration: str = "1 D",
        bar_size: str = "5 mins",
        what_to_show: str = "TRADES",
        timeout: int = 30,
        contract_params: Optional[Dict[str, Any]] = None,
    ) -> Optional[pd.DataFrame]:
        if not self.is_connected():
            print("Not connected to IBKR")
            return None

        params = dict(contract_params or {})
        asset_type = str(params.get("asset_type", "STK")).upper()
        fetcher = self._select_fetcher(asset_type)
        params.setdefault("asset_type", fetcher.asset_type)

        print(f"Requesting historical data for {symbol} ({params['asset_type']})")
        df = fetcher.fetch_historical(
            symbol,
            end_date,
            duration=duration,
            bar_size=bar_size,
            what_to_show=what_to_show,
            timeout=timeout,
            contract_params=params,
        )
        if df is not None:
            print(f"Collected {len(df)} historical bars for {symbol}")
        return df

    def start_live_stream(
        self,
        symbol: str,
        req_id: int = 2000,
        market_data_type: Optional[int] = None,
        snapshot: bool = False,
        contract_params: Optional[Dict[str, Any]] = None,
    ) -> None:
        if not self.is_connected():
            print("Not connected to IBKR")
            return

        params = dict(contract_params or {})
        asset_type = str(params.get("asset_type", "STK")).upper()
        fetcher = self._select_fetcher(asset_type)
        params.setdefault("asset_type", fetcher.asset_type)

        fetcher.start_live_stream(
            symbol,
            req_id=req_id,
            market_data_type=market_data_type,
            snapshot=snapshot,
            contract_params=params,
        )
        print(f"Started live streaming for {symbol} with req_id {req_id}")

    def stop_live_stream(self, req_id: int) -> None:
        if not self.is_connected():
            return
        self.client.cancel_market_data(req_id)
        print(f"Stopped live streaming for req_id {req_id}")

    def get_live_data(self) -> Optional[str]:
        if self.client.has_data():
            try:
                return self.client.get_next_data()
            except Exception as exc:
                print(f"Error getting live data: {exc}")
        return None

    def get_price_snapshot(
        self,
        symbol: str,
        market_data_type: int = 2,
        timeout: float = 5.0,
        req_id: int = 4000,
        contract_params: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        if not self.is_connected():
            print("Not connected to IBKR")
            return None

        params = dict(contract_params or {})
        asset_type = str(params.get("asset_type", "STK")).upper()
        fetcher = self._select_fetcher(asset_type)
        params.setdefault("asset_type", fetcher.asset_type)

        return fetcher.get_price_snapshot(
            symbol,
            market_data_type=market_data_type,
            timeout=timeout,
            req_id=req_id,
            contract_params=params,
        )

    def _select_fetcher(self, asset_type: str) -> AssetFetcherBase:
        asset = asset_type.upper()
        if asset in {"CASH"}:
            return self.forex
        if asset in {"FUT", "CONTFUT"}:
            return self.futures
        if asset == "OPT":
            return self.options
        return self.equities


def fetch_ibkr_data(symbol: str, start_date: str, end_date: str) -> Optional[pd.DataFrame]:
    """Convenience wrapper with retry logic for simple scripts."""
    _ = start_date
    fetcher = IbkrDataFetcher()

    max_retries = 3
    retry_delay = 5

    for attempt in range(max_retries):
        try:
            if fetcher.connect():
                try:
                    return fetcher.fetch_historical_data(symbol, end_date)
                finally:
                    fetcher.disconnect()
            else:
                print(f"Connection attempt {attempt + 1} failed")
        except Exception as exc:
            print(f"Attempt {attempt + 1} error: {exc}")

        if attempt < max_retries - 1:
            time.sleep(retry_delay)
            retry_delay *= 2

    print("All connection attempts failed")
    return None


if __name__ == "__main__":
    fetcher = IbkrDataFetcher()
    if fetcher.connect():
        print("IBKR connection successful")
        fetcher.start_live_stream("SPY")
        try:
            for _ in range(5):
                data = fetcher.get_live_data()
                if data:
                    print(f"Live data: {data}")
                time.sleep(1)
        finally:
            fetcher.stop_live_stream(2000)
            fetcher.disconnect()
    else:
        print("Failed to connect to IBKR")
