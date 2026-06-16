# Market Data Project

A Databricks project that ingests real-time stock market prices and financial news sentiment data, processes them through a medallion architecture (Bronze → Silver → Gold), and produces a presentation layer combining price movements with news data for surveillance and analysis.

![Architecture diagram](docs/architecture.svg)


---

## Architecture Overview

```
External APIs
  ├── Massive API        → Stock market snapshot data (prices, volume)
  └── Alpha Vantage API  → News sentiment data

Bronze Layer      → Raw ingestion, deduplication via Delta merge
Silver Layer      → Cleaned, renamed, and feature-engineered price data
Gold Layer        → Daily aggregates, rolling metrics, illiquidity ratios
Presentation Layer → News + price join, sentiment/move alignment, surveillance scores
DLT Pipeline      → Autoloader + Delta Live Tables for news data (bronze → silver → gold dims/facts)
```

---

## Project Structure

```
src/market_data_project/
├── pipelines/
│   ├── bronze_ingestion.py        # Fetches market prices → bronze Delta table
│   ├── silver_processing.py       # Bronze → silver transformations
│   ├── gold_modelling.py          # Silver → gold daily fact table
│   ├── presentation_modelling.py  # Joins prices + news, computes surveillance metrics
│   ├── news_landing_ingestion.py  # Fetches Alpha Vantage news → landing volume
│   ├── run_jobs.py                # Orchestrates bronze → silver → gold → presentation
│   ├── run_news_pipeline.py       # Orchestrates news landing ingestion
│   └── dlt/                       # Delta Live Tables pipeline (news data)
│       ├── bronze/                # Autoloader ingestion from landing volume
│       ├── silver/                # DLT silver transformations
│       └── gold/                  # Dimension and fact tables (dim_article, fact_news, etc.)
│
└── transforms/
    ├── bronze_transformations.py      # API fetch, ingestion date, bronze write
    ├── silver_transformations.py      # Column renames, timestamp conversions, feature engineering
    ├── gold_transformations.py        # Rolling averages, volatility, illiquidity, daily returns
    ├── presentation_transformations.py # Sentiment bucketing, surveillance scores, OLS beta
    ├── news_landing.py                # Alpha Vantage fetch and landing zone save
    └── utils_transformations.py       # Shared helpers (timestamp formatting, ticker formatting)
```

---

## Data Sources

| Source | API | Data |
|---|---|---|
| Massive | `api.massive.com` | Real-time stock snapshots (price, volume, OHLC) |
| Alpha Vantage | `alphavantage.co` | News sentiment scores per ticker |


---

## Databricks Jobs

| Job | Schedule | Description |
|---|---|---|
| `Bronze and Silver Processing` | Every 15 mins, Mon–Fri 09:00–21:00 (London) | Fetches market data and processes through to silver |
| `News Data Pipeline` | 14:20 and 21:20 Mon–Fri (London) | Fetches news sentiment and runs the DLT pipeline |

---

## Medallion Layers

### Bronze
- Raw market snapshots fetched from the Massive API for a set of tickers
- Written to `{catalog}.bronze.multi_stock_market_data` via Delta merge on timestamp + ticker

### Silver
- Columns renamed to human-readable names
- Timestamps converted from epoch (ms/ns) to Spark timestamp
- Rounded 15-minute datetime columns added

### Gold
- One record per ticker per day (daily_rank = 1 filter)
- Rolling N-day averages for price and volume (1–5 days)
- Rolling volatility, relative volume, overnight price gap
- Amihud Illiquidity Ratio and rank
- Written to `{catalog}.gold.fact_daily_stock_market_multi_ticker`

### Presentation
- Joins silver price data with news sentiment from `fact_news`
- Computes forward returns at 15m, 30m, 60m, and 240m intervals
- Calculates rolling volatility, move z-scores, and abnormal move flags
- Derives sentiment/move alignment, surveillance scores, and risk tiers per ticker
- Runs OLS regression (beta, r-squared, p-value) of sentiment vs. 1h return per ticker
- Written to `{catalog}.gold.pres_news_and_multi_ticker_prices` and `{catalog}.gold.fact_ticker`

---

## Catalogs

| Target | Catalog |
|---|---|
| `dev` | `prices_project_dev` |
| `uat` | `prices_project_uat` |
| `prod` | `prices_project_prod` |

---

## Local Development

### Prerequisites
- Python 3.10+
- Databricks CLI

### Install dependencies

```bash
pip install -e ".[dev]"
```

### Run tests

```bash
pytest tests/
```

### Deploy bundle

```bash
# Deploy to dev (default)
databricks bundle deploy

# Deploy to a specific target
databricks bundle deploy --target prod
```

### Run a job manually

```bash
databricks bundle run bronze_and_silver_processing --target dev
databricks bundle run news_data_pipeline --target dev
```

---

## Tests

Unit tests live in `tests/` and use PySpark in local mode (no cluster required).

| File | Coverage |
|---|---|
| `test_silver_feature_engineering.py` | Rolling metrics, z-scores, price lookback/forward joins |
| `test_presentation_transformations.py` | Column selection, 15-min rounding |
| `test_gold_transformations.py` | Gold layer transformations |
| `test_config.py` | Config loading |
