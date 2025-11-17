# IBKR Data Pipeline

This module provides a modular interface for fetching historical and live market data from Interactive Brokers (IBKR) using the JPype bridge to the IBKR API.

## Overview

The pipeline is designed with a modular architecture:
- **Bridge**: Low-level JPype connection to IBKR TWS/Gateway.
- **Client**: Manages connection, data queues, and basic operations.
- **Fetchers**: Specialized classes for different asset types (equities, forex, futures, options).
- **Facade**: `IbkrDataFetcher` combines everything for easy use.

## Key Components

### 1. Bridge (`bridge.py`)
- Handles JVM startup and shutdown.
- Provides connector to IBKR API.
- Functions: `start_jvm()`, `stop_jvm()`, `get_connector()`.

### 2. Client (`client.py`)
- `IbkrClient`: Manages IBKR connection, sends requests, handles data queues.
- Methods: `connect()`, `disconnect()`, `request_historical_data()`, `get_live_data()`, etc.

### 3. Fetchers (`fetchers/`)
- **Base (`base.py`)**: `AssetFetcherBase` - common logic for all fetchers.
- **Equities (`equities.py`)**: For stocks (STK).
- **Forex (`forex.py`)**: For currency pairs (CASH).
- **Futures (`futures.py`)**: For futures contracts (FUT), with auto-roll and contract selection.
- **Options (`options.py`)**: For options (OPT).

Each fetcher handles contract configuration and data fetching for its asset type.

### 4. Specialized Fetchers (`historical_fetcher.py`, `live_fetcher.py`)
- `fetch_ibkr_historical()`: Convenience function for historical data.
- `start_live_stream()`, `stop_live_stream()`, `get_live_data()`: For live data.

### 5. Facade (`../data_fetcher.py`)
- `IbkrDataFetcher`: Main class combining client and fetchers.
- Methods: `fetch_historical_data()`, `start_live_stream()`, `get_price_snapshot()`, etc.

## Usage

### Basic Setup
```python
from data_pipeline.data_fetcher import IbkrDataFetcher

fetcher = IbkrDataFetcher(host="127.0.0.1", port=7497, client_id=200)
fetcher.start_jvm()
if fetcher.connect():
    # Use fetcher
    fetcher.disconnect()
fetcher.stop_jvm()
```

### Fetch Historical Data
```python
df = fetcher.fetch_historical_data(
    symbol="MES",
    end_date="20251115",
    duration="1 D",
    bar_size="5 mins",
    contract_params={"asset_type": "FUT"}
)
```

### Fetch Live Data
```python
fetcher.start_live_stream("MES", req_id=1000)
while True:
    data = fetcher.get_live_data()
    if data:
        print(data)
```

### Auto-Contract Selection for Futures
Futures fetchers automatically select the front-month contract (e.g., MESZ25 for Dec 2025).
- No need to specify expiry or local_symbol manually.
- Supports micro (MES/MNQ/MYM/M2K) and mini (ES) futures.

## Asset Types Supported
- **STK**: Equities (e.g., INTC)
- **CASH**: Forex (e.g., EUR)
- **FUT**: Futures (e.g., MES, MNQ, MYM, M2K)
- **OPT**: Options (requires strike, expiry, etc.)

## Data Formats
- Historical: Pandas DataFrame with columns: timestamp, open, high, low, close, volume, barCount, wap.
- Live: String messages from IBKR (parse as needed).

## Requirements
- IBKR TWS or Gateway running.
- JPype for Java bridge.
- Pandas, NumPy.

## Notes
- All imports are lazy-loaded to avoid circular dependencies.
- Futures use auto-roll for continuous contracts.
- For large datasets, use appropriate durations and bar sizes.
- Check IBKR API docs for limits (e.g., 5 years max for most assets).

## Saving Data

To save historical data for RL training, use `Scripts/download_historical.py`. It fetches data in yearly chunks, handles fallbacks (1 min to 5 mins), and saves to CSV.

Example:
```python
python Scripts/download_historical.py  # Fetches MES 2020-2025, saves to historical_data/
```

For custom fetch and save:
```python
df = fetcher.fetch_historical_data("MES", "20251115", duration="5 Y", bar_size="1 min")
df.to_csv("MES_historical.csv")
```