from market_data_project.transforms.presentation_transformations import (
    add_next_15min_datetime_column,
    add_price_1_hour_after,
    select_price_cols_from_transformed_silver_tbl,
    select_columns_from_silver_stock_market_tbl,
)


def test_add_next_15min_datetime_column_rounds_up_to_next_boundary(spark):
    df = spark.sql(
        """
        SELECT to_timestamp('2026-04-29 10:07:31') AS ts
        """
    )

    out = add_next_15min_datetime_column(df, input_col="ts", output_col="rounded_up")
    row = out.selectExpr(
        "CAST(ts AS BIGINT) AS ts_s",
        "CAST(rounded_up AS BIGINT) AS rounded_up_s",
    ).collect()[0]

    assert row["rounded_up_s"] % (15 * 60) == 0
    assert row["rounded_up_s"] >= row["ts_s"]
    assert row["rounded_up_s"] - row["ts_s"] < (15 * 60)


def test_add_price_1_hour_after_joins_future_hour_price(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-04-29 10:00:00'), 100.0D),
          ('AAPL', to_timestamp('2026-04-29 11:00:00'), 110.0D)
        AS t(ticker, rounded_ts, nearest_min_closing_price)
        """
    )

    out = add_price_1_hour_after(
        df,
        timestamp_col="rounded_ts",
        price_col="nearest_min_closing_price",
        ticker_col="ticker",
    )

    rows = (
        out.orderBy("rounded_ts")
        .select("nearest_min_closing_price", "price_1_hour_after")
        .collect()
    )

    assert rows[0]["price_1_hour_after"] == rows[1]["nearest_min_closing_price"]
    assert rows[1]["price_1_hour_after"] is None


def test_select_columns_from_silver_stock_market_tbl_projects_expected_subset(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          (
            'AAPL',
            to_timestamp('2026-04-29 10:00:00'),
            to_timestamp('2026-04-29 10:00:00'),
            to_timestamp('2026-04-29 10:00:00'),
                        to_timestamp('2026-04-29 10:00:00'),
            1.0D, 2.0D, 3.0D, 4.0D, 5L, 6.0D, 7.0D, 8.0D,
            'EXTRA'
          )
        AS t(
          ticker,
          ingestion_date,
          updated_datetime,
          nearest_min_timestamp_at_the_start_of_the_aggregated_window,
                    nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded,
          nearest_min_opening_price,
          nearest_min_closing_price,
          nearest_min_highest_price,
          nearest_min_lowest_price,
          nearest_min_number_of_transactions,
          nearest_min_volume_including_fractional_shares,
          nearest_min_vol_traded_in_time_period,
          nearest_min_vol_weighted_average_price,
          extra_col
        )
        """
    )

    out = select_columns_from_silver_stock_market_tbl(df)

    assert out.columns == [
        "ticker",
        "ingestion_date",
        "updated_datetime",
        "nearest_min_timestamp_at_the_start_of_the_aggregated_window",
        "nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded",
        "nearest_min_opening_price",
        "nearest_min_closing_price",
        "nearest_min_highest_price",
        "nearest_min_lowest_price",
        "nearest_min_number_of_transactions",
        "nearest_min_volume_including_fractional_shares",
        "nearest_min_vol_traded_in_time_period",
        "nearest_min_vol_weighted_average_price",
    ]


def test_select_price_cols_from_transformed_silver_tbl_projects_updated_recent_min_schema(spark):
        df = spark.sql(
                """
                SELECT *
                FROM VALUES
                    (
                        'AAPL',
                        101.0D,
                        to_timestamp('2026-04-29 10:00:00'),
                        to_timestamp('2026-04-29 10:00:00'),
                        to_timestamp('2026-04-29 10:00:00'),
                        102.0D,
                        103.0D,
                        104.0D,
                        105.0D,
                        0.01D,
                        0.02D,
                        0.03D,
                        0.04D,
                        0.05D,
                        1.5D,
                        0.10D,
                        0.20D,
                        0,
                        'Normal',
                        'EXTRA'
                    )
                AS t(
                    ticker,
                    recent_min_closing_price,
                    ingestion_date,
                    recent_min_updated_datetime,
                    recent_min_updated_datetime_15_min_rounded,
                    closing_price_15m_after,
                    closing_price_30m_after,
                    closing_price_60m_after,
                    closing_price_240m_after,
                    return_15m_after,
                    return_30m_after,
                    return_60m_after,
                    return_240m_after,
                    abs_return_1h,
                    rolling_avg_1h_move,
                    rolling_volatility_1h,
                    move_z_score,
                    abnormal_move_flag,
                    abnormal_move_desc,
                    extra_col
                )
                """
        )

        out = select_price_cols_from_transformed_silver_tbl(df)

        assert "extra_col" not in out.columns
        assert out.columns == [
                "ticker",
                "recent_min_closing_price",
                "ingestion_date",
                "recent_min_updated_datetime",
                "recent_min_updated_datetime_15_min_rounded",
                "closing_price_15m_after",
                "closing_price_30m_after",
                "closing_price_60m_after",
                "closing_price_240m_after",
                "return_15m_after",
                "return_30m_after",
                "return_60m_after",
                "return_240m_after",
                "abs_return_1h",
                "rolling_avg_1h_move",
                "rolling_volatility_1h",
                "move_z_score",
                "abnormal_move_flag",
                "abnormal_move_desc",
                "return_1h",
        ]
