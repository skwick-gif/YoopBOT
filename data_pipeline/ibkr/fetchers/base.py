import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import jpype
import pandas as pd

from data_pipeline.ibkr.client import IbkrClient


class AssetFetcherBase:
    """Shared helpers for building contracts and fetching historical data."""

    asset_type: str = "STK"

    def __init__(self, client: IbkrClient):
        self.client = client

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------
    def fetch_historical(
        self,
        symbol: str,
        end_date: str,
        duration: str = "1 D",
        bar_size: str = "5 mins",
        what_to_show: str = "TRADES",
        timeout: int = 30,
        contract_params: Optional[Dict[str, Any]] = None,
    ) -> Optional[pd.DataFrame]:
        params = dict(contract_params or {})
        cfg = self._prepare_contract_configuration(symbol, params)
        asset_type = cfg["asset_type"]
        auto_roll_future = cfg.get("auto_roll", False)
        keep_up_to_date = cfg.get("keep_up_to_date", False)
        chart_options = cfg.get("chart_options")
        contract_kwargs = cfg.get("contract_kwargs", {})

        try:
            base_contract = self._create_contract(symbol, asset_type=asset_type, **contract_kwargs)
            contract = self._resolve_contract(
                base_contract,
                asset_type=asset_type,
                auto_roll_future=auto_roll_future,
                contract_filters=contract_kwargs,
            )
        except Exception as exc:
            print(f"Error creating contract: {exc}")
            return None

        if end_date:
            end_date_time = f"{end_date} 23:59:59 US/Eastern"
        else:
            end_date_time = ""

        if asset_type == "CONTFUT" or (asset_type == "FUT" and auto_roll_future):
            end_date_time = ""

        self.client.drain_hist_queue()
        req_id = self._next_request_id()

        try:
            self.client.request_historical_data(
                req_id,
                contract,
                end_date_time,
                duration,
                bar_size,
                what_to_show,
                1,
                1,
                keep_up_to_date,
                chart_options,
            )
        except Exception as exc:
            print(f"Error requesting historical data: {exc}")
            return None

        rows, end_received = self._collect_historical_rows(req_id, timeout)

        try:
            self.client.cancel_historical_data(req_id)
        except Exception:
            pass
        finally:
            self.client.drain_hist_queue()

        if not rows:
            if not end_received:
                print("Historical data collection ended without end marker (possibly timeout)")
            else:
                print("No historical data received")
            return None

        df = pd.DataFrame(rows)
        df["timestamp"] = df["timestamp"].apply(self._strip_ib_timezone)
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
        df.dropna(subset=["timestamp"], inplace=True)
        df.set_index("timestamp", inplace=True)
        df.sort_index(inplace=True)
        return df

    def start_live_stream(
        self,
        symbol: str,
        req_id: int = 2000,
        market_data_type: Optional[int] = None,
        snapshot: bool = False,
        contract_params: Optional[Dict[str, Any]] = None,
    ) -> None:
        params = dict(contract_params or {})
        cfg = self._prepare_contract_configuration(symbol, params)
        asset_type = cfg["asset_type"]
        contract_kwargs = cfg["contract_kwargs"]

        contract = self._create_contract(symbol, asset_type=asset_type, **contract_kwargs)
        contract = self._resolve_contract(
            contract,
            asset_type=asset_type,
            auto_roll_future=cfg.get("auto_roll", False),
            contract_filters=contract_kwargs,
        )

        self.client.drain_data_queue()
        if market_data_type is not None:
            self.client.set_market_data_type(int(market_data_type))

        self.client.request_market_data(req_id, contract, snapshot=snapshot)

    def stop_live_stream(self, req_id: int) -> None:
        self.client.cancel_market_data(req_id)

    def get_price_snapshot(
        self,
        symbol: str,
        market_data_type: int = 2,
        timeout: float = 5.0,
        req_id: int = 4000,
        contract_params: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        params = dict(contract_params or {})
        cfg = self._prepare_contract_configuration(symbol, params)
        asset_type = cfg["asset_type"]
        contract_kwargs = cfg["contract_kwargs"]

        contract = self._create_contract(symbol, asset_type=asset_type, **contract_kwargs)
        contract = self._resolve_contract(
            contract,
            asset_type=asset_type,
            auto_roll_future=cfg.get("auto_roll", False),
            contract_filters=contract_kwargs,
        )

        self.client.drain_data_queue()
        self.client.set_market_data_type(market_data_type)
        self.client.request_market_data(req_id, contract, snapshot=True)

        field_map = {1: "bid", 2: "ask", 4: "last", 6: "high", 7: "low", 9: "close"}
        size_map = {0: "bid_size", 3: "ask_size", 5: "last_size", 8: "volume"}
        snapshot: Dict[str, Any] = {}

        start = time.time()
        try:
            while time.time() - start < timeout:
                if self.client.has_data():
                    msg = self.client.get_next_data()
                    if not msg:
                        continue
                    if msg.startswith("IB_ERROR"):
                        print(f"[DEBUG] Price snapshot error: {msg}")
                        continue

                    parts = msg.split(",")
                    if len(parts) < 2:
                        continue

                    try:
                        ticker_id = int(parts[1])
                    except ValueError:
                        continue

                    if ticker_id != req_id:
                        continue

                    if parts[0] == "TICK_PRICE" and len(parts) >= 5:
                        try:
                            field = int(parts[2])
                            price = float(parts[3])
                        except ValueError:
                            continue
                        name = field_map.get(field)
                        if name:
                            snapshot[name] = price
                    elif parts[0] == "TICK_SIZE" and len(parts) >= 4:
                        try:
                            field = int(parts[2])
                            size = int(float(parts[3]))
                        except ValueError:
                            continue
                        name = size_map.get(field)
                        if name:
                            snapshot[name] = size

                    if "last" in snapshot or ("bid" in snapshot and "ask" in snapshot):
                        break
                else:
                    time.sleep(0.1)
        finally:
            self.client.cancel_market_data(req_id)
            self.client.drain_data_queue()

        if not snapshot:
            print(f"No price snapshot received for {symbol}")
            return None
        return snapshot

    # ------------------------------------------------------------------
    # Hook points for subclasses
    # ------------------------------------------------------------------
    def _prepare_contract_configuration(self, symbol: str, params: Dict[str, Any]) -> Dict[str, Any]:
        asset_type = params.pop("asset_type", self.asset_type).upper()
        auto_roll = params.pop("auto_roll", False)
        keep_up_to_date = bool(params.pop("keepUpToDate", False))
        chart_options = params.pop("chartOptions", None)
        return {
            "asset_type": asset_type,
            "auto_roll": auto_roll,
            "keep_up_to_date": keep_up_to_date,
            "chart_options": chart_options,
            "contract_kwargs": params,
        }

    # ------------------------------------------------------------------
    # Contract helpers
    # ------------------------------------------------------------------
    def _create_contract(self, symbol: str, asset_type: str = "STK", **kwargs):
        try:
            Contract = jpype.JClass("com.ib.client.Contract")
            contract = Contract()
        except Exception as exc:
            raise RuntimeError(f"Unable to create Java Contract: {exc}")

        def _set(attr_name: str, value):
            if value in (None, ""):
                return
            try:
                getattr(contract, attr_name)(value)
            except Exception:
                try:
                    setattr(contract, attr_name, value)
                except Exception:
                    pass

        asset_type = asset_type.upper()
        _set("symbol", symbol)
        _set("secType", asset_type)

        exchange_default = "SMART"
        currency_default = "USD"

        if asset_type == "CASH":
            exchange_default = "IDEALPRO"
        elif asset_type in {"FUT", "CONTFUT"}:
            exchange_default = kwargs.get("exchange", "GLOBEX")
        elif asset_type == "CMDTY":
            exchange_default = kwargs.get("exchange", "SMART")

        _set("exchange", kwargs.pop("exchange", exchange_default))
        _set("currency", kwargs.pop("currency", currency_default))

        if hasattr(contract, "primaryExch"):
            _set("primaryExch", kwargs.pop("primaryExch", kwargs.get("primary_exchange")))

        if asset_type == "FUT":
            _set("lastTradeDateOrContractMonth", kwargs.pop("lastTradeDateOrContractMonth", kwargs.pop("expiry", None)))
            _set("multiplier", kwargs.pop("multiplier", "50"))
            _set("tradingClass", kwargs.pop("tradingClass", None))
        elif asset_type == "CONTFUT":
            _set("multiplier", kwargs.pop("multiplier", None))
            _set("tradingClass", kwargs.pop("tradingClass", None))
        elif asset_type == "OPT":
            _set("lastTradeDateOrContractMonth", kwargs.pop("lastTradeDateOrContractMonth", kwargs.pop("expiry", None)))
            _set("strike", kwargs.pop("strike", None))
            _set("right", kwargs.pop("right", None))
            _set("multiplier", kwargs.pop("multiplier", "100"))
            _set("tradingClass", kwargs.pop("tradingClass", None))
        elif asset_type == "CASH":
            _set("symbol", kwargs.pop("base", symbol))
            _set("currency", kwargs.pop("quote", kwargs.pop("currency", currency_default)))

        if "includeExpired" in kwargs:
            _set("includeExpired", bool(kwargs.pop("includeExpired")))

        for key, value in list(kwargs.items()):
            _set(key, value)

        return contract

    def _resolve_contract(
        self,
        base_contract,
        timeout: float = 5.0,
        asset_type: Optional[str] = None,
        auto_roll_future: bool = False,
        contract_filters: Optional[Dict[str, Any]] = None,
    ):
        filters = contract_filters or {}

        req_id = self._next_request_id()
        self.client.drain_data_queue()
        self.client.request_contract_details(req_id, base_contract)

        detail_rows: List[Dict[str, Any]] = []
        start = time.time()
        while time.time() - start < timeout:
            if self.client.has_data():
                msg = self.client.get_next_data()
                if not msg:
                    continue
                if msg.startswith(f"CONTRACT_DETAILS,{req_id},"):
                    payload = msg.split(",", 2)[2]
                    record = {}
                    for part in payload.split(";"):
                        if not part:
                            continue
                        key, _, value = part.partition("=")
                        record[key] = value
                    detail_rows.append(record)
                elif msg.startswith(f"CONTRACT_DETAILS_END,{req_id}"):
                    break
                elif msg.startswith("IB_ERROR"):
                    print(f"[DEBUG] Contract details message: {msg}")
            else:
                time.sleep(0.05)

        self.client.cancel_contract_details(req_id)

        if not detail_rows:
            return base_contract

        def _matches_filters(row: Dict[str, Any]) -> bool:
            for key, expected in filters.items():
                if expected in (None, ""):
                    continue
                actual = row.get(key)
                if actual is None or str(actual).strip().upper() != str(expected).strip().upper():
                    return False
            if asset_type and row.get("secType", "").upper() not in (asset_type.upper(), ""):
                return False
            return True

        filtered_rows = [row for row in detail_rows if _matches_filters(row)] or detail_rows

        def _parse_expiry(val: str):
            if not val:
                return None
            val = val.strip()
            if len(val) >= 8:
                try:
                    return datetime.strptime(val[:8], "%Y%m%d").date()
                except ValueError:
                    pass
            if len(val) >= 6:
                try:
                    return datetime.strptime(val[:6], "%Y%m").date()
                except ValueError:
                    pass
            return None

        selected = None
        if auto_roll_future and asset_type in {"FUT", "CONTFUT"}:
            today = datetime.now(timezone.utc).date()
            candidates: List[Tuple[Optional[Any], Dict[str, Any]]] = []
            for row in filtered_rows:
                expiry = _parse_expiry(row.get("lastTradeDateOrContractMonth", ""))
                if expiry is None:
                    continue
                candidates.append((expiry, row))
            if candidates:
                candidates.sort(key=lambda item: item[0])
                for expiry, row in candidates:
                    if expiry and expiry >= today:
                        selected = row
                        break
                if selected is None:
                    selected = candidates[-1][1]

        if selected is None:
            selected = filtered_rows[0]

        conid_val = selected.get("conid")
        try:
            conid = int(float(conid_val)) if conid_val else 0
        except Exception:
            conid = 0
        if not conid:
            return base_contract

        Contract = jpype.JClass("com.ib.client.Contract")
        resolved = Contract()

        def _assign(attr, value):
            if value in (None, ""):
                return
            try:
                getattr(resolved, attr)(value)
            except Exception:
                try:
                    setattr(resolved, attr, value)
                except Exception:
                    pass

        _assign("conid", conid)

        symbol = selected.get("symbol") or (base_contract.symbol() if hasattr(base_contract, "symbol") else "")
        sec_type = selected.get("secType") or (base_contract.secType() if hasattr(base_contract, "secType") else "STK")
        exchange = selected.get("exchange") or (base_contract.exchange() if hasattr(base_contract, "exchange") else "SMART")
        currency = selected.get("currency") or (base_contract.currency() if hasattr(base_contract, "currency") else "USD")
        primary = selected.get("primaryExch") or ""
        trading_class = selected.get("tradingClass") or symbol
        local_symbol = selected.get("localSymbol") or ""
        expiry = selected.get("lastTradeDateOrContractMonth") or ""
        multiplier = selected.get("multiplier") or ""

        _assign("symbol", symbol)
        _assign("secType", sec_type)
        _assign("exchange", exchange)
        _assign("currency", currency)
        _assign("tradingClass", trading_class)
        if primary:
            _assign("primaryExch", primary)
        if local_symbol:
            _assign("localSymbol", local_symbol)
        if expiry:
            _assign("lastTradeDateOrContractMonth", expiry)
        if multiplier:
            _assign("multiplier", multiplier)

        include_expired = selected.get("includeExpired")
        if include_expired not in (None, ""):
            include_val = str(include_expired).strip().lower() in {"1", "true", "yes"}
            _assign("includeExpired", include_val)

        return resolved

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _strip_ib_timezone(value: Any) -> Any:
        if not isinstance(value, str):
            return value
        text = value.strip()
        if not text:
            return text
        base, sep, tz_part = text.rpartition(" ")
        if sep and ("/" in tz_part or tz_part.upper() in {"UTC", "GMT"}):
            return base
        return text

    def _collect_historical_rows(self, req_id: int, timeout: int) -> Tuple[List[Dict[str, Any]], bool]:
        rows: List[Dict[str, Any]] = []
        end_received = False
        start_time = time.time()

        while time.time() - start_time < timeout:
            if self.client.has_historical():
                raw = self.client.get_next_historical()
                if not raw:
                    continue
                if raw.startswith("HISTORICAL_DATA_END"):
                    end_received = True
                    break
                if raw.startswith("IB_ERROR"):
                    print(f"[DEBUG] Historical IB_ERROR: {raw}")
                    continue
                parts = raw.split(",")
                if parts[0] != "HISTORICAL_DATA" or len(parts) < 11:
                    continue
                try:
                    rows.append(
                        {
                            "timestamp": parts[2],
                            "open": float(parts[3]),
                            "high": float(parts[4]),
                            "low": float(parts[5]),
                            "close": float(parts[6]),
                            "volume": int(float(parts[7])),
                            "barCount": int(float(parts[8])) if parts[8] else 0,
                            "wap": float(parts[9]) if parts[9] else 0.0,
                        }
                    )
                except ValueError:
                    continue
            elif self.client.has_data():
                msg = self.client.get_next_data()
                if msg and msg.startswith("IB_ERROR"):
                    print(f"[DEBUG] Historical request error: {msg}")
            else:
                time.sleep(0.1)
        return rows, end_received

    @staticmethod
    def _next_request_id() -> int:
        return int(time.time() * 1000) % 900000 + 5000
