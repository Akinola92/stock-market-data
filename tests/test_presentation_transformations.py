from market_data_project.transforms.presentation_transformations import (
    add_next_15min_datetime_column,
    select_price_cols_from_transformed_silver_tbl,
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
