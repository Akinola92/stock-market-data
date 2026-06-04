import pytest

from market_data_project.transforms.silver_transformations import (
    abs_return_1h,
    abnormal_move_flag,
    add_price_1_hour_ago,
    add_rounded_datetime_column,
    closing_price_15_mins_after,
    closing_price_30_mins_after,
    closing_price_1_hour_after,
    closing_price_4_hours_after,
    move_z_score,
    n_window_post_closing_price,
    one_hour_ago_return,
    rolling_avg_1h_move,
    rolling_volatility_1h,
)


def test_add_rounded_datetime_column_rounds_down_to_15_minutes(spark):
    df = spark.sql(
        """
        SELECT to_timestamp('2026-04-29 10:07:31') AS ts
        """
    )

    out = add_rounded_datetime_column(df, input_col="ts", output_col="rounded")
    row = out.selectExpr(
        "CAST(ts AS BIGINT) AS ts_s",
        "CAST(rounded AS BIGINT) AS rounded_s",
    ).collect()[0]

    assert row["rounded_s"] % (15 * 60) == 0
    assert row["rounded_s"] <= row["ts_s"]
    assert row["ts_s"] - row["rounded_s"] < (15 * 60)


def test_add_price_1_hour_ago_joins_prior_hour_price(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-04-29 10:00:00'), 100.0D),
          ('AAPL', to_timestamp('2026-04-29 11:00:00'), 110.0D)
        AS t(ticker, rounded_ts, nearest_min_closing_price)
        """
    )

    out = add_price_1_hour_ago(
        df,
        timestamp_col="rounded_ts",
        price_col="nearest_min_closing_price",
        ticker_col="ticker",
    )

    rows = (
        out.orderBy("rounded_ts")
        .select("nearest_min_closing_price", "price_1_hour_ago")
        .collect()
    )

    assert rows[0]["price_1_hour_ago"] is None
    assert rows[1]["price_1_hour_ago"] == rows[0]["nearest_min_closing_price"]


def test_one_hour_ago_return_computes_ratio_minus_one(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          (110.0D, 100.0D)
        AS t(nearest_min_closing_price, price_1h_ago)
        """
    )

    out = one_hour_ago_return(
        df,
        starting_price_col="nearest_min_closing_price",
        col_1h_ago_price_col="price_1h_ago",
    )

    row = out.select("1h_ago_return").collect()[0]
    assert row["1h_ago_return"] == pytest.approx(-0.09090909090909091)


def test_abs_return_1h_creates_absolute_value_column(spark):
    df = spark.sql(
        """
        SELECT CAST(-0.25 AS DOUBLE) AS return_1h
        """
    )

    out = abs_return_1h(df, return_1h_col="return_1h")
    row = out.select("abs_return_1h").collect()[0]

    assert row["abs_return_1h"] == pytest.approx(0.25)


def test_rolling_avg_and_volatility_are_partitioned_by_ticker(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-04-29 10:00:00'), 0.10D),
          ('AAPL', to_timestamp('2026-04-29 10:15:00'), 0.20D),
          ('MSFT', to_timestamp('2026-04-29 10:00:00'), 0.40D)
        AS t(ticker, updated_datetime, abs_return_1h)
        """
    )

    out = rolling_avg_1h_move(df)
    out = rolling_volatility_1h(out)

    rows = (
        out.orderBy("ticker", "updated_datetime")
        .select("ticker", "rolling_avg_1h_move", "rolling_volatility_1h")
        .collect()
    )

    assert rows[0]["ticker"] == "AAPL"
    assert rows[0]["rolling_avg_1h_move"] == pytest.approx(0.10)
    assert rows[0]["rolling_volatility_1h"] is None

    assert rows[1]["ticker"] == "AAPL"
    assert rows[1]["rolling_avg_1h_move"] == pytest.approx(0.15)
    assert rows[1]["rolling_volatility_1h"] == pytest.approx(0.070710678, rel=1e-6)

    assert rows[2]["ticker"] == "MSFT"
    assert rows[2]["rolling_avg_1h_move"] == pytest.approx(0.40)
    assert rows[2]["rolling_volatility_1h"] is None


def test_move_z_score_and_abnormal_move_flag_work_together(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          (0.31D, 0.10D),
          (0.10D, CAST(NULL AS DOUBLE))
        AS t(closing_price_1_hour_after, rolling_volatility_1h)
        """
    )

    out = move_z_score(df)
    out = abnormal_move_flag(out, z_score_threshold=2.0)

    rows = out.collect()
    assert rows[0]["move_z_score"] == pytest.approx(3.1)
    assert rows[0]["abnormal_move_flag"] == 1
    assert rows[0]["abnormal_move_desc"] == "Extreme"

    assert rows[1]["move_z_score"] is None
    assert rows[1]["abnormal_move_flag"] == 0
    assert rows[1]["abnormal_move_desc"] == "Not enough history"


def test_closing_price_15_mins_after_joins_future_price(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-04-29 10:00:00'), 100.0D),
          ('AAPL', to_timestamp('2026-04-29 10:15:00'), 101.5D),
          ('AAPL', to_timestamp('2026-04-29 10:30:00'), 103.0D)
        AS t(ticker, rounded_ts, nearest_min_closing_price)
        """
    )

    out = closing_price_15_mins_after(
        df,
        timestamp_col="rounded_ts",
        price_col="nearest_min_closing_price",
        ticker_col="ticker",
    )

    rows = (
        out.orderBy("rounded_ts")
        .select("nearest_min_closing_price", "closing_price_15_mins_after")
        .collect()
    )

    assert rows[0]["closing_price_15_mins_after"] == 101.5
    assert rows[1]["closing_price_15_mins_after"] == 103.0
    assert rows[2]["closing_price_15_mins_after"] is None


def test_closing_price_30_mins_after_joins_future_price(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-04-29 10:00:00'), 100.0D),
          ('AAPL', to_timestamp('2026-04-29 10:30:00'), 105.0D),
          ('AAPL', to_timestamp('2026-04-29 11:00:00'), 108.0D)
        AS t(ticker, rounded_ts, nearest_min_closing_price)
        """
    )

    out = closing_price_30_mins_after(
        df,
        timestamp_col="rounded_ts",
        price_col="nearest_min_closing_price",
        ticker_col="ticker",
    )

    rows = (
        out.orderBy("rounded_ts")
        .select("nearest_min_closing_price", "closing_price_30_mins_after")
        .collect()
    )

    assert rows[0]["closing_price_30_mins_after"] == 105.0
    assert rows[1]["closing_price_30_mins_after"] == 108.0
    assert rows[2]["closing_price_30_mins_after"] is None


def test_closing_price_1_hour_after_joins_future_price(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-04-29 10:00:00'), 100.0D),
          ('AAPL', to_timestamp('2026-04-29 11:00:00'), 110.0D),
          ('AAPL', to_timestamp('2026-04-29 12:00:00'), 115.0D)
        AS t(ticker, rounded_ts, nearest_min_closing_price)
        """
    )

    out = closing_price_1_hour_after(
        df,
        timestamp_col="rounded_ts",
        price_col="nearest_min_closing_price",
        ticker_col="ticker",
    )

    rows = (
        out.orderBy("rounded_ts")
        .select("nearest_min_closing_price", "closing_price_1_hour_after")
        .collect()
    )

    assert rows[0]["closing_price_1_hour_after"] == 110.0
    assert rows[1]["closing_price_1_hour_after"] == 115.0
    assert rows[2]["closing_price_1_hour_after"] is None


def test_closing_price_4_hours_after_joins_future_price(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-04-29 10:00:00'), 100.0D),
          ('AAPL', to_timestamp('2026-04-29 14:00:00'), 120.0D),
          ('AAPL', to_timestamp('2026-04-29 18:00:00'), 125.0D)
        AS t(ticker, rounded_ts, nearest_min_closing_price)
        """
    )

    out = closing_price_4_hours_after(
        df,
        timestamp_col="rounded_ts",
        price_col="nearest_min_closing_price",
        ticker_col="ticker",
    )

    rows = (
        out.orderBy("rounded_ts")
        .select("nearest_min_closing_price", "closing_price_4_hours_after")
        .collect()
    )

    assert rows[0]["closing_price_4_hours_after"] == 120.0
    assert rows[1]["closing_price_4_hours_after"] == 125.0
    assert rows[2]["closing_price_4_hours_after"] is None


def test_closing_price_functions_partition_by_ticker(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-04-29 10:00:00'), 100.0D),
          ('AAPL', to_timestamp('2026-04-29 11:00:00'), 110.0D),
          ('MSFT', to_timestamp('2026-04-29 10:00:00'), 200.0D),
          ('MSFT', to_timestamp('2026-04-29 11:00:00'), 205.0D)
        AS t(ticker, rounded_ts, nearest_min_closing_price)
        """
    )

    out = closing_price_1_hour_after(
        df,
        timestamp_col="rounded_ts",
        price_col="nearest_min_closing_price",
        ticker_col="ticker",
    )

    rows = (
        out.orderBy("ticker", "rounded_ts")
        .select("ticker", "nearest_min_closing_price", "closing_price_1_hour_after")
        .collect()
    )

    assert rows[0]["ticker"] == "AAPL"
    assert rows[0]["closing_price_1_hour_after"] == 110.0
    assert rows[2]["ticker"] == "MSFT"
    assert rows[2]["closing_price_1_hour_after"] == 205.0


def test_n_window_post_closing_price_uses_expected_named_columns(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-04-29 10:00:00'), 100.0D),
          ('AAPL', to_timestamp('2026-04-29 10:15:00'), 101.0D),
          ('AAPL', to_timestamp('2026-04-29 10:30:00'), 102.0D),
          ('AAPL', to_timestamp('2026-04-29 10:45:00'), 103.0D),
          ('AAPL', to_timestamp('2026-04-29 11:00:00'), 104.0D)
        AS t(ticker, rounded_ts, nearest_min_closing_price)
        """
    )

    out = n_window_post_closing_price(
        df,
        n=4,
        closing_price_col="nearest_min_closing_price",
        date_col="rounded_ts",
    )

    rows = out.orderBy("rounded_ts").select("closing_price_1_hour_after").collect()
    assert rows[0]["closing_price_1_hour_after"] == 104.0
    assert rows[1]["closing_price_1_hour_after"] is None
