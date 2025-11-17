from typing import Any, Dict

from data_pipeline.ibkr.fetchers.base import AssetFetcherBase


class OptionsFetcher(AssetFetcherBase):
    asset_type = "OPT"

    def _prepare_contract_configuration(self, symbol: str, params: Dict[str, Any]) -> Dict[str, Any]:
        config = super()._prepare_contract_configuration(symbol, params)
        config.setdefault("contract_kwargs", {})
        config["contract_kwargs"].setdefault("exchange", "SMART")
        config["contract_kwargs"].setdefault("multiplier", "100")
        return config
