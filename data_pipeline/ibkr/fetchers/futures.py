from datetime import datetime, timedelta
from typing import Any, Dict

from data_pipeline.ibkr.fetchers.base import AssetFetcherBase


class FuturesFetcher(AssetFetcherBase):
    asset_type = "FUT"

    def _get_next_contract_month(self) -> datetime:
        """Get the next futures contract month (Mar, Jun, Sep, Dec)."""
        now = datetime.now()
        contract_months = [3, 6, 9, 12]
        for month in contract_months:
            if month > now.month:
                return datetime(now.year, month, 1)
        return datetime(now.year + 1, 3, 1)

    def _get_third_friday(self, year: int, month: int) -> datetime:
        """Calculate the third Friday of the given month."""
        first_day = datetime(year, month, 1)
        # weekday: 0=Monday, 4=Friday
        days_to_first_friday = (4 - first_day.weekday()) % 7
        first_friday = first_day + timedelta(days=days_to_first_friday)
        third_friday = first_friday + timedelta(days=14)
        return third_friday

    def _prepare_contract_configuration(self, symbol: str, params: Dict[str, Any]) -> Dict[str, Any]:
        config = super()._prepare_contract_configuration(symbol, params)
        config.setdefault("contract_kwargs", {})
        kwargs = config["contract_kwargs"]
        kwargs.setdefault("exchange", "GLOBEX")
        config.setdefault("auto_roll", True)

        # Auto-set local_symbol if not provided
        if "local_symbol" not in kwargs and "expiry" not in kwargs:
            contract_date = self._get_next_contract_month()
            expiry = self._get_third_friday(contract_date.year, contract_date.month)
            month_codes = {3: 'H', 6: 'M', 9: 'U', 12: 'Z'}
            month_code = month_codes[contract_date.month]
            year_digit = str(contract_date.year)[-2:]
            local_symbol = f"{symbol}{month_code}{year_digit}"
            kwargs["local_symbol"] = local_symbol
            print(f"Auto-selected contract: {local_symbol} (expiry: {expiry.date()})")

        return config
