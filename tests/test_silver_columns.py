from market_data_project.transforms.silver_transformations import (
    stock_market_bronze_to_silver_transformations,
)


def test_silver_column_mapping_renames_expected_fields(spark):
    bronze_df = spark.sql(
        """
        SELECT
          101.5D AS `ticker.day.c`,
          123.0D AS `ticker.day.dv`,
          1710000000000L AS `ticker.min.t`,
          1710000000000000000L AS `ticker.updated`,
          'AAPL' AS `ticker.ticker`,
          to_timestamp('2026-03-01 12:00:00') AS ingestion_date
        """
    )

    row = (
        stock_market_bronze_to_silver_transformations(bronze_df)
        .select(
            "recent_closing_price",
            "recent_volume_including_fractional_shares",
            "ticker",
        )
        .collect()[0]
    )

    assert row["recent_closing_price"] == 101.5
    assert row["recent_volume_including_fractional_shares"] == 123.0
    assert row["ticker"] == "AAPL"
