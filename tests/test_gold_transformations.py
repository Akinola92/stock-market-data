import pytest

from market_data_project.transforms.gold_transformations import (
    average_volume_traded,
    convert_datetime_col_to_date,
    create_daily_rank_col,
    daily_Amihud_Illiquidity_Ratio,
    daily_Amihud_Illiquidity_Ratio_rank,
    daily_return_pct,
    filter_silver_df_for_daily_rank_eq_1,
    n_day_prior_closing_price,
    n_day_window_average_closing_price,
    n_day_window_average_volume_traded,
    n_day_rolling_volatility,
    overnight_price_gap,
    relative_volume,
    select_columns_for_gold_fact_table,
)


def test_convert_datetime_col_to_date_adds_date_column(spark):
    df = spark.sql(
        """
        SELECT to_timestamp('2026-03-01 12:34:56') AS ingestion_date
        """
    )

    out = convert_datetime_col_to_date(df, "ingestion_date")
    row = out.select("date_format_ingestion_date").collect()[0]

    assert str(row["date_format_ingestion_date"]) == "2026-03-01"


def test_create_daily_rank_col_marks_latest_row_per_ticker_and_date(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_timestamp('2026-03-01 10:00:00'), to_date('2026-03-01')),
          ('AAPL', to_timestamp('2026-03-01 12:00:00'), to_date('2026-03-01')),
          ('AAPL', to_timestamp('2026-03-02 09:00:00'), to_date('2026-03-02')),
          ('MSFT', to_timestamp('2026-03-01 11:00:00'), to_date('2026-03-01'))
        AS t(ticker, ingestion_date, date_format_ingestion_date)
        """
    )

    out = create_daily_rank_col(df)

    rows = (
        out.select("ticker", "date_format_ingestion_date", "ingestion_date", "daily_rank")
        .orderBy("ticker", "date_format_ingestion_date", "ingestion_date")
        .collect()
    )

    assert rows[0]["daily_rank"] == 2
    assert rows[1]["daily_rank"] == 1
    assert rows[2]["daily_rank"] == 1
    assert rows[3]["daily_rank"] == 1


def test_filter_silver_df_for_daily_rank_eq_1_keeps_only_latest(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', 2),
          ('AAPL', 1),
          ('MSFT', 1)
        AS t(ticker, daily_rank)
        """
    )

    out = filter_silver_df_for_daily_rank_eq_1(df)
    rows = out.orderBy("ticker").collect()

    assert len(rows) == 2
    assert rows[0]["ticker"] == "AAPL"
    assert rows[1]["ticker"] == "MSFT"


def test_n_day_prior_closing_price_uses_lag_and_zero_default(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_date('2026-03-01'), 100.0D),
          ('AAPL', to_date('2026-03-02'), 110.0D),
          ('AAPL', to_date('2026-03-03'), 120.0D)
        AS t(ticker, ingestion_date, recent_closing_price)
        """
    )

    out = n_day_prior_closing_price(
        df, n=1, closing_price_col="recent_closing_price", date_col="ingestion_date"
    )

    vals = [
        r["days_prior_closing_price_1"]
        for r in out.orderBy("ingestion_date").select("days_prior_closing_price_1").collect()
    ]

    assert vals == [0.0, 100.0, 110.0]


def test_n_day_window_averages_compute_expected_values(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_date('2026-03-01'), 10.0D, 100.0D),
          ('AAPL', to_date('2026-03-02'), 20.0D, 110.0D),
          ('AAPL', to_date('2026-03-03'), 30.0D, 120.0D)
        AS t(ticker, ingestion_date, recent_volume_traded, recent_closing_price)
        """
    )

    out = n_day_window_average_volume_traded(
        df, n=2, volume_column="recent_volume_traded", date_col="ingestion_date"
    )
    out = n_day_window_average_closing_price(
        out, n=2, closing_price_column="recent_closing_price", date_col="ingestion_date"
    )

    rows = (
        out.orderBy("ingestion_date")
        .select("2_days_average_volume_traded", "2_days_average_closing_price")
        .collect()
    )

    assert [r["2_days_average_volume_traded"] for r in rows] == [10.0, 15.0, 25.0]
    assert [r["2_days_average_closing_price"] for r in rows] == [100.0, 105.0, 115.0]


def test_n_day_rolling_volatility_uses_custom_price_columns(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', to_date('2026-03-01'), 100.0D, 95.0D),
          ('AAPL', to_date('2026-03-02'), 110.0D, 100.0D),
          ('AAPL', to_date('2026-03-03'), 120.0D, 110.0D)
        AS t(ticker, ingestion_date, todays_closing_price, yesterdays_closing_price)
        """
    )

    out = n_day_rolling_volatility(
        df,
        n=2,
        date_col="ingestion_date",
        closing_price_col="todays_closing_price",
        previous_day_closing_price_col="yesterdays_closing_price",
    )

    rows = out.orderBy("ingestion_date").select("2_days_rolling_volatility").collect()
    assert rows[0]["2_days_rolling_volatility"] is None
    assert rows[1]["2_days_rolling_volatility"] == pytest.approx(0.03349453174041542, rel=1e-6)
    assert rows[2]["2_days_rolling_volatility"] is not None
    assert rows[2]["2_days_rolling_volatility"] > 0


def test_relative_volume_overnight_gap_amihud_and_return_pct(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', 200.0D, 100.0D, 100.0D, 110.0D, 100.0D),
          ('MSFT', 300.0D, 100.0D, 200.0D, 198.0D, 180.0D)
        AS t(ticker, recent_volume_traded, average_volume_traded, previous_day_closing_price, recent_opening_price, recent_closing_price)
        """
    )

    out = relative_volume(df, "recent_volume_traded")
    out = overnight_price_gap(out, "recent_opening_price", "previous_day_closing_price")
    out = daily_Amihud_Illiquidity_Ratio(
        out,
        "recent_opening_price",
        "recent_closing_price",
        "recent_volume_traded",
    )
    out = daily_return_pct(out, "recent_closing_price", "previous_day_closing_price")

    rows = {r["ticker"]: r for r in out.collect()}

    assert rows["AAPL"]["relative_volume"] == pytest.approx(2.0)
    assert rows["AAPL"]["overnight_price_gap_pct"] == pytest.approx(10.0)
    assert rows["AAPL"]["daily_Amihud_Illiquidity_Ratio"] == pytest.approx(-0.00045454545454545455)
    assert rows["AAPL"]["daily_return_pct"] == pytest.approx(0.0)

    assert rows["MSFT"]["relative_volume"] == pytest.approx(3.0)
    assert rows["MSFT"]["overnight_price_gap_pct"] == pytest.approx(-1.0)
    assert rows["MSFT"]["daily_Amihud_Illiquidity_Ratio"] == pytest.approx(-0.00030303030303030303)
    assert rows["MSFT"]["daily_return_pct"] == pytest.approx(-10.0)


def test_daily_amihud_rank_orders_descending_by_illiquidity(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', 0.10D),
          ('AAPL', 0.50D),
          ('MSFT', 0.30D),
          ('MSFT', 0.20D)
        AS t(ticker, daily_Amihud_Illiquidity_Ratio)
        """
    )

    out = daily_Amihud_Illiquidity_Ratio_rank(df)
    ranked = sorted(
        [
            (r["ticker"], r["daily_Amihud_Illiquidity_Ratio"], r["illiquidity_rank"])
            for r in out.collect()
        ]
    )

    assert ranked == [
        ("AAPL", 0.1, 2),
        ("AAPL", 0.5, 1),
        ("MSFT", 0.2, 2),
        ("MSFT", 0.3, 1),
    ]


def test_select_columns_for_gold_fact_table_returns_expected_projection(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          (
            to_timestamp('2026-03-01 12:00:00'),
            to_date('2026-03-01'),
            'AAPL',
            101.0D,
            100.0D,
            102.0D,
            99.0D,
            1000.0D,
            1001.0D,
            100.5D,
            98.0D,
            0.001D,
            1,
            3.0D,
            100.0D,
            101.0D,
            102.0D,
            103.0D,
            104.0D,
            900.0D,
            910.0D,
            920.0D,
            930.0D,
            940.0D,
            0.1D,
            0.2D,
            0.3D,
            1.1D,
            2.2D,
            'EXTRA'
          )
        AS t(
          ingestion_date,
          date_format_ingestion_date,
          ticker,
          recent_closing_price,
          recent_opening_price,
          recent_highest_price,
          recent_lowest_price,
          recent_volume_traded,
          recent_volume_including_fractional_shares,
          recent_volume_weighted_average_price,
          previous_day_closing_price,
          daily_Amihud_Illiquidity_Ratio,
          illiquidity_rank,
          daily_return_pct,
          overall_average_closing_price,
          2_days_average_closing_price,
          3_days_average_closing_price,
          4_days_average_closing_price,
          5_days_average_closing_price,
          average_volume_traded,
          2_days_average_volume_traded,
          3_days_average_volume_traded,
          4_days_average_volume_traded,
          5_days_average_volume_traded,
          3_days_rolling_volatility,
          4_days_rolling_volatility,
          5_days_rolling_volatility,
          relative_volume,
          overnight_price_gap_pct,
          extra_col
        )
        """
    )

    out = select_columns_for_gold_fact_table(df)

    assert "extra_col" not in out.columns
    assert out.columns == [
        "ingestion_date",
        "date_format_ingestion_date",
        "ticker",
        "recent_closing_price",
        "recent_opening_price",
        "recent_highest_price",
        "recent_lowest_price",
        "recent_volume_traded",
        "recent_volume_including_fractional_shares",
        "recent_volume_weighted_average_price",
        "previous_day_closing_price",
        "daily_Amihud_Illiquidity_Ratio",
        "illiquidity_rank",
        "daily_return_pct",
        "overall_average_closing_price",
        "2_days_average_closing_price",
        "3_days_average_closing_price",
        "4_days_average_closing_price",
        "5_days_average_closing_price",
        "average_volume_traded",
        "2_days_average_volume_traded",
        "3_days_average_volume_traded",
        "4_days_average_volume_traded",
        "5_days_average_volume_traded",
        "3_days_rolling_volatility",
        "4_days_rolling_volatility",
        "5_days_rolling_volatility",
        "relative_volume",
        "overnight_price_gap_pct",
    ]
