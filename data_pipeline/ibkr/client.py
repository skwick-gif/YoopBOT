import time
from typing import Optional

import jpype

from data_pipeline.ibkr.bridge import get_connector, start_jvm


class IbkrClient:
    """Thin wrapper around the JPype IBKR connector with queue helpers."""

    def __init__(self, host: str = "127.0.0.1", port: int = 7497, client_id: int = 1):
        self.host = host
        self.port = int(port)
        self.client_id = int(client_id)
        self.connector = None
        self.connected = False

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------
    def connect(self) -> bool:
        """Open the gateway connection via the bridge."""
        print("[DEBUG] IbkrClient.connect() called")
        try:
            if not jpype.isJVMStarted():
                print("[DEBUG] JVM not started, calling start_jvm()...")
                start_jvm()
                print("[DEBUG] start_jvm() finished")
            else:
                print("[DEBUG] JVM already started")

            print("[DEBUG] Calling get_connector()...")
            self.connector = get_connector(self.host, self.port, self.client_id)
            print("[DEBUG] get_connector() returned")
            print("[DEBUG] Calling self.connector.connect()...")
            self.connector.connect()
            print("[DEBUG] self.connector.connect() finished")

            time.sleep(1)
            print("[DEBUG] Checking self.connector.isConnected()...")
            if not self.connector.isConnected():
                print("[DEBUG] self.connector.isConnected() returned False")
                return False

            self.connected = True
            try:
                print("[DEBUG] Calling reqMarketDataType(1)...")
                self.connector._client.reqMarketDataType(1)
                print("[DEBUG] reqMarketDataType(1) finished")
            except Exception as e:
                print(f"[DEBUG] Exception in reqMarketDataType: {e}")
                pass
            print("[DEBUG] IbkrClient.connect() returning True")
            return True
        except Exception as e:
            print(f"[DEBUG] Exception in IbkrClient.connect: {e}")
            self.connector = None
            self.connected = False
            return False

    def disconnect(self) -> None:
        if self.connector and self.connected:
            try:
                self.connector.disconnect()
            finally:
                self.connected = False

    def is_connected(self) -> bool:
        if not self.connector:
            return False
        try:
            return bool(self.connector.isConnected())
        except Exception:
            return False

    # ------------------------------------------------------------------
    # Queue helpers
    # ------------------------------------------------------------------
    def has_data(self) -> bool:
        return bool(self.connector and self.connector.hasData())

    def get_next_data(self) -> Optional[str]:
        if not self.connector:
            return None
        return self.connector.getNextData()

    def has_historical(self) -> bool:
        return bool(self.connector and self.connector.hasHistoricalData())

    def get_next_historical(self) -> Optional[str]:
        if not self.connector:
            return None
        return self.connector.getNextHistoricalData()

    def drain_data_queue(self) -> None:
        if not self.connector:
            return
        try:
            while self.connector.hasData():
                self.connector.getNextData()
        except Exception:
            pass

    def drain_hist_queue(self) -> None:
        if not self.connector:
            return
        try:
            while self.connector.hasHistoricalData():
                self.connector.getNextHistoricalData()
        except Exception:
            pass

    # ------------------------------------------------------------------
    # IBKR client passthroughs
    # ------------------------------------------------------------------
    def request_historical_data(self, *args, **kwargs) -> None:
        if self.connector:
            self.connector.requestHistoricalData(*args, **kwargs)

    def cancel_historical_data(self, req_id: int) -> None:
        if self.connector:
            self.connector.cancelHistoricalData(req_id)

    def request_market_data(self, *args, **kwargs) -> None:
        if self.connector:
            self.connector.requestMarketData(*args, **kwargs)

    def cancel_market_data(self, req_id: int) -> None:
        if self.connector:
            self.connector.cancelMarketData(req_id)

    def set_market_data_type(self, market_data_type: int) -> None:
        if self.connector:
            try:
                self.connector._client.reqMarketDataType(int(market_data_type))
            except Exception:
                pass

    def request_account_summary(self, *args, **kwargs) -> None:
        if self.connector:
            self.connector._client.reqAccountSummary(*args, **kwargs)

    def cancel_account_summary(self, req_id: int) -> None:
        if self.connector:
            try:
                self.connector._client.cancelAccountSummary(int(req_id))
            except Exception:
                pass

    def request_contract_details(self, req_id: int, contract) -> None:
        if self.connector:
            self.connector._client.reqContractDetails(int(req_id), contract)

    def cancel_contract_details(self, req_id: int) -> None:
        if self.connector:
            try:
                self.connector._client.cancelContractDetails(int(req_id))
            except Exception:
                pass

    def request_positions(self) -> None:
        if self.connector:
            try:
                self.connector._client.reqPositions()
            except Exception:
                pass

    def cancel_positions(self) -> None:
        if self.connector:
            try:
                self.connector._client.cancelPositions()
            except Exception:
                pass

    def request_market_depth(self, *args, **kwargs) -> None:
        if self.connector:
            try:
                self.connector._client.reqMktDepth(*args, **kwargs)
            except Exception:
                pass

    def cancel_market_depth(self, req_id: int) -> None:
        if self.connector:
            try:
                self.connector._client.cancelMktDepth(int(req_id))
            except Exception:
                pass