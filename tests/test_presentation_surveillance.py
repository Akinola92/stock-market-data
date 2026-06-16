import pytest

from market_data_project.transforms.presentation_transformations import (
    add_risk_tier,
    calc_beta_rsquared_pvalue_risk,
    surv_score,
)


# ─────────────────────────── surv_score ───────────────────────────

def test_surv_score_applies_correct_weights(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', 0.5D, 0.2D, 0.8D),
          ('MSFT', 1.0D, 1.0D, 1.0D)
        AS t(ticker, abnormal_move_rate, extreme_move_rate, alignment_rate)
        """
    )

    out = surv_score(df)
    rows = {r["ticker"]: r["surv_score"] for r in out.select("ticker", "surv_score").collect()}

    # AAPL: 0.40*0.5 + 0.35*0.2 + 0.25*0.8 = 0.20 + 0.07 + 0.20 = 0.47
    assert rows["AAPL"] == pytest.approx(0.47)
    # MSFT: 0.40*1.0 + 0.35*1.0 + 0.25*1.0 = 1.0
    assert rows["MSFT"] == pytest.approx(1.0)


def test_surv_score_treats_nan_alignment_as_zero(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', 0.5D, 0.2D, CAST('NaN' AS DOUBLE))
        AS t(ticker, abnormal_move_rate, extreme_move_rate, alignment_rate)
        """
    )

    out = surv_score(df)
    row = out.select("surv_score").collect()[0]

    # 0.40*0.5 + 0.35*0.2 + 0.25*0 = 0.20 + 0.07 + 0.0 = 0.27
    assert row["surv_score"] == pytest.approx(0.27)


def test_surv_score_is_zero_for_all_zero_inputs(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', 0.0D, 0.0D, 0.0D)
        AS t(ticker, abnormal_move_rate, extreme_move_rate, alignment_rate)
        """
    )

    out = surv_score(df)
    row = out.select("surv_score").collect()[0]

    assert row["surv_score"] == pytest.approx(0.0)


# ─────────────────────────── add_risk_tier ───────────────────────────

def test_add_risk_tier_classifies_all_three_tiers(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('HIGH',   0.35D),
          ('MEDIUM', 0.20D),
          ('LOW',    0.10D)
        AS t(ticker, surv_score)
        """
    )

    out = add_risk_tier(df)
    rows = {r["ticker"]: r["risk_tier"] for r in out.collect()}

    assert rows["HIGH"]   == "High"
    assert rows["MEDIUM"] == "Medium"
    assert rows["LOW"]    == "Low"


def test_add_risk_tier_boundary_values(spark):
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('EXACTLY_HIGH',   0.30D),
          ('EXACTLY_MEDIUM', 0.15D),
          ('JUST_BELOW_MED', 0.14D)
        AS t(ticker, surv_score)
        """
    )

    out = add_risk_tier(df)
    rows = {r["ticker"]: r["risk_tier"] for r in out.collect()}

    assert rows["EXACTLY_HIGH"]   == "High"
    assert rows["EXACTLY_MEDIUM"] == "Medium"
    assert rows["JUST_BELOW_MED"] == "Low"


# ─────────────────────────── calc_beta_rsquared_pvalue_risk ───────────────────────────

def test_calc_beta_ols_returns_correct_slope_for_linear_relationship(spark):
    # Perfect linear relationship y = 2x → slope = 2.0, r_squared = 1.0
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', 0.1D, 0.2D),
          ('AAPL', 0.2D, 0.4D),
          ('AAPL', 0.3D, 0.6D),
          ('AAPL', 0.4D, 0.8D),
          ('AAPL', 0.5D, 1.0D)
        AS t(ticker, overall_sentiment_score, return_1h)
        """
    )

    ticker_df = spark.sql("SELECT 'AAPL' AS ticker")

    out = calc_beta_rsquared_pvalue_risk(df, ticker_df, MIN_ARTICLES_FOR_OLS=5)
    row = out.select("slope", "r_squared", "beta_significant").collect()[0]

    assert row["slope"] == pytest.approx(2.0, rel=1e-4)
    assert row["r_squared"] == pytest.approx(1.0, rel=1e-4)
    assert row["beta_significant"] == 1


def test_calc_beta_ols_returns_nulls_when_below_min_articles(spark):
    # Only 3 articles — below the default threshold of 5
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('MSFT', 0.1D, 0.2D),
          ('MSFT', 0.2D, 0.4D),
          ('MSFT', 0.3D, 0.6D)
        AS t(ticker, overall_sentiment_score, return_1h)
        """
    )

    ticker_df = spark.sql("SELECT 'MSFT' AS ticker")

    out = calc_beta_rsquared_pvalue_risk(df, ticker_df, MIN_ARTICLES_FOR_OLS=5)
    row = out.select("slope", "r_squared").collect()[0]

    assert row["slope"] is None
    assert row["r_squared"] is None


def test_calc_beta_ols_filters_null_sentiment_rows(spark):
    # 3 valid rows + 3 null-sentiment rows → only 3 usable, below threshold → nulls
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', 0.1D,               0.2D),
          ('AAPL', 0.2D,               0.4D),
          ('AAPL', 0.3D,               0.6D),
          ('AAPL', CAST(NULL AS DOUBLE), 0.5D),
          ('AAPL', CAST(NULL AS DOUBLE), 0.3D),
          ('AAPL', CAST(NULL AS DOUBLE), 0.1D)
        AS t(ticker, overall_sentiment_score, return_1h)
        """
    )

    ticker_df = spark.sql("SELECT 'AAPL' AS ticker")

    out = calc_beta_rsquared_pvalue_risk(df, ticker_df, MIN_ARTICLES_FOR_OLS=5)
    row = out.select("slope").collect()[0]

    assert row["slope"] is None


def test_calc_beta_ols_handles_multiple_tickers(spark):
    # AAPL has enough data, MSFT does not
    df = spark.sql(
        """
        SELECT *
        FROM VALUES
          ('AAPL', 0.1D, 0.2D),
          ('AAPL', 0.2D, 0.4D),
          ('AAPL', 0.3D, 0.6D),
          ('AAPL', 0.4D, 0.8D),
          ('AAPL', 0.5D, 1.0D),
          ('MSFT', 0.1D, 0.5D),
          ('MSFT', 0.2D, 0.3D)
        AS t(ticker, overall_sentiment_score, return_1h)
        """
    )

    ticker_df = spark.sql(
        """
        SELECT * FROM VALUES ('AAPL'), ('MSFT') AS t(ticker)
        """
    )

    out = calc_beta_rsquared_pvalue_risk(df, ticker_df, MIN_ARTICLES_FOR_OLS=5)
    rows = {r["ticker"]: r for r in out.select("ticker", "slope", "r_squared").collect()}

    assert rows["AAPL"]["slope"] == pytest.approx(2.0, rel=1e-4)
    assert rows["AAPL"]["r_squared"] == pytest.approx(1.0, rel=1e-4)
    assert rows["MSFT"]["slope"] is None
