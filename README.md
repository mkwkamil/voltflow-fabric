# voltflow-fabric

Analytics and streaming data project built on Microsoft Fabric, based on the same domain as my [VoltFlow](https://github.com/mkwkamil/voltflow) app.

VoltFlow handles single-house 24h scheduling in Java/PostgreSQL. Here I'm building the analytical side: collecting historical Polish energy market data (PSE 15-min RCE prices, Open-Meteo weather, NBP exchange rates) and simulated household telemetry to analyze seasonal savings and real-time grid events.

## Current state

### Workspace & CI/CD
- `VoltFlow-Dev` and `VoltFlow-Prod` workspaces running on Fabric F64 trial
- Git integration connected to the `dev` branch (`/fabric`)
- Deployment pipeline (`VoltFlow-Deploy`: `Dev` -> `Prod`)

### Bronze layer (`lh_voltflow_bronze`)
Raw append-only Delta tables with ingestion metadata (`batch_id`, `ingested_at_utc`) kept without deduplication so downstream layers can be replayed from raw data:
- `bronze_pse_rce` and `bronze_pse_pdgsz` - 15-min RCE prices and grid status from PSE API v2 (handles OData `nextLink` pagination)
- `bronze_open_meteo` - hourly irradiance, cloud cover, and temperature for Krakow, Warszawa, and Gdansk (combines archive API with forecast API to cover the ~2-day archive delay)
- `bronze_nbp_eur` - EUR/PLN rates from NBP API (splits requests into 85-day chunks due to NBP's 93-day limit and ignores HTTP 404 on weekends/holidays)
- `meta_watermark` - tracks the last loaded date per source for incremental runs

### Silver layer (`lh_voltflow_silver`)
Schema-enabled Lakehouse (`silver` schema) with Change Data Feed enabled, deterministic deduplication (`row_number()` by `ingested_at_utc`), and idempotent Delta `MERGE` upserts:
- `silver.pse_rce_15min` - parsed 15-min RCE prices normalized to UTC and `Europe/Warsaw`, flagging negative price slots and DST transition days (92/100 slots instead of 96)
- `silver.pse_grid_status` - hourly PSE grid status mapped to `RECOMMENDED_USE`, `NORMAL`, `SAVING_RECOMMENDED`, and `SAVING_REQUIRED`
- `silver.weather_hourly` - exploded hourly Open-Meteo weather arrays per city (prioritizes `archive` records over `forecast`, then latest ingestion timestamp)
- `silver.nbp_eur_daily` - continuous daily EUR/PLN table with forward-fill across weekends and holidays
- `silver.mlv_market_15min_clean` - Materialized Lake View joining PSE prices, grid status, and NBP rates with declarative data quality checks (`CONSTRAINT ... CHECK (...) ON MISMATCH DROP`)

### Orchestration
- `pl_voltflow_bronze_ingest` - initializes `meta_watermark`, then runs all 3 Bronze PySpark notebooks in parallel (`Retry = 2`, 30s interval); parameterized for `backfill` (initial 180-day load) and `incremental` (2-5 day lookback overlap)
- `pl_voltflow_silver_transform` - runs the Silver PSE and Weather/NBP notebooks in parallel (`Retry = 1`), then refreshes `silver.mlv_market_15min_clean`
- `pl_voltflow_daily_master` - chains `pl_voltflow_bronze_ingest` -> `pl_voltflow_silver_transform` (`Wait on completion`) and runs daily at 15:30 CET, after PSE publishes next-day prices

*Work in progress ...*
