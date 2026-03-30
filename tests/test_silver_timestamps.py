from market_data_project.transforms.silver_transformations import (
    stock_market_bronze_to_silver_transformations,
)


def test_silver_timestamp_conversions_use_expected_epoch_units(spark):
    """Verify timestamp unit conversions by asserting actual output values."""
    min_ts_ms = 1710000000000
    updated_ns = 1710000000000000000

    bronze_df = spark.sql(
        f"""
        SELECT
          CAST(101.5 AS DOUBLE) AS `ticker.day.c`,
          CAST(123.0 AS DOUBLE) AS `ticker.day.dv`,
          CAST({min_ts_ms} AS BIGINT) AS `ticker.min.t`,
          CAST({updated_ns} AS BIGINT) AS `ticker.updated`,
          'AAPL' AS `ticker.ticker`,
          to_timestamp('2026-03-01 12:00:00') AS ingestion_date
        """
    )

    silver_df = stock_market_bronze_to_silver_transformations(bronze_df).selectExpr(
        "CAST(nearest_min_timestamp_at_the_start_of_the_aggregated_window AS BIGINT) AS min_ts_s",
        "CAST(updated_datetime AS BIGINT) AS updated_ts_s",
    )

    row = silver_df.collect()[0]
    assert row["min_ts_s"] == min_ts_ms // 1000
    assert row["updated_ts_s"] == updated_ns // 1_000_000_000


def test_silver_orders_rows_by_latest_ingestion_date_first(spark):
    """Verify output is sorted descending by ingestion_date."""
    bronze_df = spark.sql(
        """
        SELECT *
        FROM VALUES
          (100.0D, 10.0D, 1710000000000L, 1710000000000000000L, 'OLD', to_timestamp('2026-03-01 12:00:00')),
          (200.0D, 20.0D, 1710000060000L, 1710000060000000000L, 'NEW', to_timestamp('2026-03-01 12:01:00'))
        AS t(`ticker.day.c`, `ticker.day.dv`, `ticker.min.t`, `ticker.updated`, `ticker.ticker`, ingestion_date)
        """
    )

    rows = (
        stock_market_bronze_to_silver_transformations(bronze_df)
        .select("ticker", "ingestion_date")
        .collect()
    )

    assert rows[0]["ticker"] == "NEW"
    assert rows[1]["ticker"] == "OLD"
