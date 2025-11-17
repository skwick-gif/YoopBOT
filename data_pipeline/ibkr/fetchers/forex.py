from typing import Any, Dict

from data_pipeline.ibkr.fetchers.base import AssetFetcherBase


class ForexFetcher(AssetFetcherBase):
    asset_type = "CASH"

    def _prepare_contract_configuration(self, symbol: str, params: Dict[str, Any]) -> Dict[str, Any]:
        config = super()._prepare_contract_configuration(symbol, params)
        config.setdefault("contract_kwargs", {})
        config["contract_kwargs"].setdefault("exchange", "IDEALPRO")
        return config
