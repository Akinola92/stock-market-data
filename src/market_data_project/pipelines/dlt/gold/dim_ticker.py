import dlt
from pyspark.sql.functions import col, lit, row_number, max
from pyspark.sql.window import Window

# ── ID Registry Table ──────────────────────────────────────────────────────────
@dlt.table(
    name="dim_news_ticker_id_registry",
    table_properties={"quality": "gold"},
    comment="Surrogate key registry for tickers"
)
def dim_news_ticker_id_registry():
    CATALOG = spark.conf.get("project.catalog")
    try:
        existing = spark.read.table(f"{CATALOG}.gold.dim_news_ticker_id_registry")
    except:
        existing = spark.createDataFrame([], "ticker STRING, ticker_id LONG")

    incoming = dlt.read("LIVE.news_silver").select("ticker").distinct()

    new_tickers = incoming.join(existing, on="ticker", how="left_anti")

    max_id = existing.agg(max("ticker_id")).collect()[0][0] or 0

    window = Window.orderBy("ticker")
    new_tickers_with_id = new_tickers.withColumn(
        "ticker_id",
        row_number().over(window) + lit(max_id)
    )

    return existing.union(new_tickers_with_id)