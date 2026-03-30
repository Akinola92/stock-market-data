from market_data_project.transforms.silver_transformations import (
    stock_market_bronze_to_silver_transformations,
)


def test_within_trading_hours_flag_sets_expected_values(spark):
    """Verify trading flag logic: null/blank volume -> N, otherwise -> Y."""
    bronze_df = spark.sql(
        """
        SELECT *
        FROM VALUES
          (101.5D, CAST(NULL AS DOUBLE), 1710000000000L, 1710000000000000000L, 'AAPL', to_timestamp('2026-03-01 12:00:00')),
          (120.5D, 50.0D, 1710000060000L, 1710000060000000000L, 'MSFT', to_timestamp('2026-03-01 12:01:00'))
        AS t(`ticker.day.c`, `ticker.day.dv`, `ticker.min.t`, `ticker.updated`, `ticker.ticker`, ingestion_date)
        """
    )

    result = {
        row["ticker"]: row["within_trading_hours_flag"]
        for row in stock_market_bronze_to_silver_transformations(bronze_df)
        .select("ticker", "within_trading_hours_flag")
        .collect()
    }

    assert result["AAPL"] == "N"
    assert result["MSFT"] == "Y"


def test_within_trading_hours_flag_treats_blank_volume_as_n(spark):
    """Verify blank string volume is classified as outside trading hours (N)."""
    bronze_df = spark.sql(
        """
        SELECT
          101.5D AS `ticker.day.c`,
          CAST('   ' AS STRING) AS `ticker.day.dv`,
          1710000000000L AS `ticker.min.t`,
          1710000000000000000L AS `ticker.updated`,
          'BLANK_VOL' AS `ticker.ticker`,
          to_timestamp('2026-03-01 12:00:00') AS ingestion_date
        """
    )

    row = (
        stock_market_bronze_to_silver_transformations(bronze_df)
        .select("within_trading_hours_flag")
        .collect()[0]
    )
    assert row["within_trading_hours_flag"] == "N"
