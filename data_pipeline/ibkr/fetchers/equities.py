from data_pipeline.ibkr.fetchers.base import AssetFetcherBase


class EquitiesFetcher(AssetFetcherBase):
    asset_type = "STK"
