from pyspark.sql import DataFrame




def select_price_cols_from_transformed_silver_tbl(df: DataFrame) -> DataFrame:
    """
    Selects price and return metric columns from the transformed silver table for presentation.

    Args:
        df: Spark DataFrame from the transformed silver table

    Returns:
        Spark DataFrame containing ticker, price, return, volatility, and move flag columns,
        with return_60m_after aliased as return_1h
    """
    return df.select("ticker", \
                     "recent_min_closing_price", \
                     "ingestion_date", \
                     "recent_min_updated_datetime", \
                     "recent_min_updated_datetime_15_min_rounded" , \
                        "closing_price_15m_after" , \
                        "closing_price_30m_after" , \
                        "closing_price_60m_after" , \
                        "closing_price_240m_after", \
                        "return_15m_after", \
                        "return_30m_after", \
                        "return_60m_after", \
                        "return_240m_after", \
                        "abs_return_1h", \
                        "rolling_avg_1h_move", \
                        "rolling_volatility_1h", \
                        "move_z_score", \
                        "abnormal_move_flag", "abnormal_move_desc").withColumn("return_1h", col("return_60m_after"))



from pyspark.sql.functions import col, expr,  ceil, from_unixtime, unix_timestamp



def add_next_15min_datetime_column(df: DataFrame, input_col: str, output_col: str = "next_rounded_datetime") -> DataFrame:
    """
    Adds a column with timestamps rounded up to the next 15-minute boundary.

    Args:
        df: Spark DataFrame containing the input timestamp column
        input_col: Name of the column to round up
        output_col: Name for the new column (default: "next_rounded_datetime")

    Returns:
        Spark DataFrame with the additional ceiling-rounded timestamp column
    """
    return df.withColumn(
        output_col,
        from_unixtime(
            ceil(unix_timestamp(col(input_col)) / (15 * 60)) * (15 * 60)
        ).cast("timestamp")
    )


################################################################
################################################################
################################################################

def sentiment_bucket(df):
    """
    Classifies overall sentiment score into Positive, Negative, Neutral, or Unknown buckets.

    Positive threshold: >= 0.5, Negative threshold: <= -0.5, Unknown when score is null.

    Args:
        df: Spark DataFrame containing an overall_sentiment_score column

    Returns:
        Spark DataFrame with an additional sentiment_bucket column
    """
    import pyspark.sql.functions as F

    SENTIMENT_POS_THRESHOLD = 0.5
    SENTIMENT_NEG_THRESHOLD = -0.5

    df = df.withColumn("sentiment_bucket", F.when(F.col("overall_sentiment_score").isNull(), "Unknown")
                                        .when((F.col("overall_sentiment_score")) >=SENTIMENT_POS_THRESHOLD, "Positive")
                                        .when((F.col("overall_sentiment_score")) <= SENTIMENT_NEG_THRESHOLD, "Negative")
                                        .otherwise("Neutral"))
    return df





def abnormal_move_flag(df:DataFrame, z_score_threshold: float = 3.0) -> DataFrame:
    """
    Flags abnormal and extreme price movements based on z-score thresholds.

    Adds an abnormal_move_flag (z > 2), an extreme_move_flag (z > 3), and a descriptive
    abnormal_move_desc column (Extreme / Abnormal / Elevated / Normal / Not enough history).

    Args:
        df: Spark DataFrame containing a move_z_score column
        z_score_threshold: Unused legacy parameter, thresholds are hardcoded at 2 and 3 (default: 3.0)

    Returns:
        Spark DataFrame with additional abnormal_move_flag, extreme_move_flag, and abnormal_move_desc columns
    """
    import pyspark.sql.functions as F
    df = df.withColumn("abnormal_move_flag", F.when(F.abs(F.col("move_z_score")) > 2, 1).otherwise(0))
    df = df.withColumn("extreme_move_flag", F.when(F.abs(F.col("move_z_score")) > 3, 1).otherwise(0))
    df = df.withColumn("abnormal_move_desc", F.when(F.col("move_z_score").isNull(), "Not enough history")
                                            .when(F.abs(F.col("move_z_score")) >= 3, "Extreme")
                                            .when(F.abs(F.col("move_z_score")) >= 2, "Abnormal")
                                            .when(F.abs(F.col("move_z_score")) >= 1, "Elevated")
                                            .otherwise("Normal"))

    return df

def sentiment_move_aligned(df):
    """
    Adds flags indicating whether the sentiment direction matches the 1-hour price return direction.

    Computes boolean sentiment_positive, sentiment_negative, return_positive, return_negative columns,
    then derives sentiment_move_aligned (1 if both point in the same direction, else 0).

    Args:
        df: Spark DataFrame containing overall_sentiment_score and return_1h columns

    Returns:
        Spark DataFrame with additional sentiment/return direction flags and sentiment_move_aligned column
    """
    from pyspark.sql.functions import col

    SENTIMENT_POS_THRESHOLD = 0.5
    SENTIMENT_NEG_THRESHOLD = -0.5

    return df.withColumn("sentiment_positive", col("overall_sentiment_score") > SENTIMENT_POS_THRESHOLD) \
        .withColumn("sentiment_negative",  col("overall_sentiment_score") < SENTIMENT_NEG_THRESHOLD ) \
        .withColumn("return_positive" , col("return_1h") > 0 ) \
        .withColumn("return_negative" , col("return_1h") < 0 ) \
        .withColumn("sentiment_move_aligned", ((col("sentiment_positive") & col("return_positive")) | (col("sentiment_negative") & col("return_negative")) ).cast("int"))

def ticker_fact_table(df):
    """
    Aggregates per-ticker statistics for the fact table including alignment rates, move rates, and z-scores.

    Args:
        df: Spark DataFrame containing sentiment_move_aligned, abnormal_move_flag, extreme_move_flag,
            time_published, move_z_score, and ticker columns

    Returns:
        Spark DataFrame grouped by ticker with alignment_rate, abnormal_move_rate, extreme_move_rate,
        time_min, time_max, avg_z_flagged, and avg_z_unflagged columns
    """
    from pyspark.sql.functions import mean, min as spark_min, max as spark_max, col, isnan, when, abs as spark_abs

    # Calculate per-ticker rates
    agg_df = (
        df.groupBy("ticker")
        .agg(
            mean("sentiment_move_aligned").alias("alignment_rate"),
            mean("abnormal_move_flag").alias("abnormal_move_rate"),
            mean("extreme_move_flag").alias("extreme_move_rate"),
            spark_min("time_published").alias("time_min"),
            spark_max("time_published").alias("time_max"),
            mean(when(col("abnormal_move_flag") == 1, spark_abs(col("move_z_score")))).alias("avg_z_flagged"),
            mean(when(col("abnormal_move_flag") == 0, spark_abs(col("move_z_score")))).alias("avg_z_unflagged")
        )
    )
    return agg_df

def add_span_days_per_ticker(ticker_df):
    """
    Adds a column calculating the total day span between the first and last article per ticker.

    Args:
        ticker_df: Spark DataFrame containing time_min and time_max timestamp columns per ticker

    Returns:
        Spark DataFrame with an additional span_days column
    """
    ticker_df = ticker_df.withColumn(
        "span_days",
        (col("time_max").cast("long") - col("time_min").cast("long")) / (60*60*24)
    )
    return ticker_df

def add_article_count_per_ticker(fact_df, ticker_df):
    """
    Joins article count and articles-per-day metrics to the ticker fact DataFrame.

    Args:
        fact_df: Spark DataFrame containing individual article rows with a ticker column
        ticker_df: Spark DataFrame grouped by ticker containing span_days

    Returns:
        Spark DataFrame with additional n (total articles) and articles_per_day columns
    """
    from pyspark.sql.functions import count

    # Add article count per ticker
    ticker_df = ticker_df.join(
        fact_df.groupBy("ticker").agg(count("*").alias("n")),
        on="ticker",
        how="left"
    )

    # Calculate articles_per_day per ticker
    ticker_df = ticker_df.withColumn(
        "articles_per_day",
        col("n") / col("span_days")
    )

    return ticker_df

def surv_score(ticker_df):
    """
    Calculates a weighted surveillance score combining abnormal move rate, extreme move rate, and alignment rate.

    Weights: abnormal_move_rate (0.40), extreme_move_rate (0.35), alignment_rate (0.25).
    NaN alignment_rate values are treated as 0.

    Args:
        ticker_df: Spark DataFrame containing abnormal_move_rate, extreme_move_rate, and alignment_rate columns

    Returns:
        Spark DataFrame with an additional surv_score column
    """
    from pyspark.sql.functions import mean, min as spark_min, max as spark_max, col, isnan, when, abs as spark_abs

    # Surveillance score weights (must sum to 1.0)
    SURV_WEIGHT_ABNORMAL   = 0.40
    SURV_WEIGHT_EXTREME    = 0.35
    SURV_WEIGHT_ALIGNMENT  = 0.25

    ticker_df = ticker_df.withColumn(
        "surv_score",
        SURV_WEIGHT_ABNORMAL  * col("abnormal_move_rate") +
        SURV_WEIGHT_EXTREME   * col("extreme_move_rate")  +
        SURV_WEIGHT_ALIGNMENT * when(
            isnan(col("alignment_rate")), 0
        ).otherwise(col("alignment_rate"))
    )

    return ticker_df


def add_risk_tier(ticker_df):
    """
    Classifies tickers into High, Medium, or Low risk tiers based on their surveillance score.

    High: surv_score >= 0.30, Medium: surv_score >= 0.15, Low: otherwise.

    Args:
        ticker_df: Spark DataFrame containing a surv_score column

    Returns:
        Spark DataFrame with an additional risk_tier column
    """
    from pyspark.sql.functions import when, col

    ticker_df = ticker_df.withColumn(
        "risk_tier",
        when(col("surv_score") >= 0.30, "High")
        .when(col("surv_score") >= 0.15, "Medium")
        .otherwise("Low")
    )

    return ticker_df


def calc_gap_hours_since_last(df):
    """
    Adds columns for hours elapsed since the previous article and a coverage gap flag per ticker.

    Uses a window function ordered by time_published to calculate the lag. A coverage gap is
    flagged when the gap exceeds 24 hours.

    Args:
        df: Spark DataFrame containing ticker and time_published columns

    Returns:
        Spark DataFrame with additional prev_time_published, gap_hours_since_last,
        and coverage_gap_flag columns
    """
    COVERAGE_GAP_HOURS       =  24     # hours of silence = coverage gap

    from pyspark.sql.window import Window
    from pyspark.sql.functions import col, lag, unix_timestamp, when

    w = Window.partitionBy("ticker").orderBy("time_published")

    df = df.withColumn(
        "prev_time_published",
        lag("time_published").over(w)
    ).withColumn(
        "gap_hours_since_last",
        (
            (unix_timestamp("time_published") - unix_timestamp("prev_time_published")) / 3600
        )
    )

    df = df.withColumn(
        "coverage_gap_flag",
        when(col("gap_hours_since_last") >= COVERAGE_GAP_HOURS, 1).otherwise(0)
    )

    return df

def gaps_per_ticker(df, ticker_df):
    """
    Aggregates coverage gap statistics per ticker and joins them to the ticker fact DataFrame.

    Calculates total number of gaps, maximum gap in hours, and average gap in hours per ticker.

    Args:
        df: Spark DataFrame containing gap_hours_since_last and ticker columns
        ticker_df: Spark DataFrame grouped by ticker to join gap metrics onto

    Returns:
        Spark DataFrame with additional n_gaps, max_gap_h, and avg_gap_h columns
    """
    from pyspark.sql.functions import col, max as spark_max, mean, sum as spark_sum

    COVERAGE_GAP_HOURS       =  24     # hours of silence = coverage gap

    # Filter out nulls
    gaps = df.where(col("gap_hours_since_last").isNotNull())

    # Per-ticker aggregations
    gaps_per_ticker = (
        gaps.groupBy("ticker")
        .agg(
            spark_sum((col("gap_hours_since_last") >= COVERAGE_GAP_HOURS).cast("int")).alias("n_gaps"),
            spark_max("gap_hours_since_last").alias("max_gap_h"),
            mean("gap_hours_since_last").alias("avg_gap_h")
        )
    )

    ticker_df = ticker_df.join(    gaps_per_ticker,    on="ticker",    how="left")

    return ticker_df

def calc_post_gap_metrics(df,ticker_df):
    """
    Calculates average volatility and absolute return for articles published after a coverage gap.

    Args:
        df: Spark DataFrame containing coverage_gap_flag, rolling_volatility_1h, abs_return_1h,
            and ticker columns
        ticker_df: Spark DataFrame grouped by ticker to join post-gap metrics onto

    Returns:
        Spark DataFrame with additional avg_post_gap_vol and avg_post_gap_ret columns
    """
    from pyspark.sql.functions import col, mean

    post_gap_per_ticker = (
        df.where(col("coverage_gap_flag") == 1)
        .groupBy("ticker")
        .agg(
            mean("rolling_volatility_1h").alias("avg_post_gap_vol"),
            mean("abs_return_1h").alias("avg_post_gap_ret")
        )
    )

    # Join to your grouped ticker dataframe
    ticker_df = ticker_df.join(post_gap_per_ticker, on="ticker", how="left")

    return ticker_df

def calc_beta_rsquared_pvalue_risk(df, ticker_df, MIN_ARTICLES_FOR_OLS=5):
    """
    Runs OLS regression per ticker to calculate beta, r-squared, and p-value using a Pandas UDF.

    Filters out rows with null sentiment or return values and skips tickers with fewer than
    MIN_ARTICLES_FOR_OLS articles. Returns null OLS fields for tickers that don't meet the threshold
    or where regression fails.

    Args:
        df: Spark DataFrame containing overall_sentiment_score, return_1h, and ticker columns
        ticker_df: Spark DataFrame grouped by ticker to join OLS results onto
        MIN_ARTICLES_FOR_OLS: Minimum number of articles required to run regression (default: 5)

    Returns:
        Spark DataFrame with additional slope, intercept, r_val, p_val, se, r_squared,
        and beta_significant columns joined by ticker
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
    import pandas as pd
    from scipy import stats

    # Filter out rows with nulls in required columns
    filtered = df.dropna(subset=["overall_sentiment_score", "return_1h"])

    # Only keep tickers with enough articles
    article_counts = (
        filtered.groupBy("ticker")
        .agg(F.count("*").alias("n_articles"))
        .where(F.col("n_articles") >= MIN_ARTICLES_FOR_OLS)
    )
    filtered = filtered.join(article_counts.select("ticker"), on="ticker", how="inner")

    # Define output schema — mirrors the old results dict exactly
    result_schema = StructType([
        StructField("ticker",           StringType(), True),
        StructField("slope",            DoubleType(), True),
        StructField("intercept",        DoubleType(), True),
        StructField("r_val",            DoubleType(), True),
        StructField("p_val",            DoubleType(), True),
        StructField("se",               DoubleType(), True),
        StructField("r_squared",        DoubleType(), True),
        StructField("beta_significant", IntegerType(), True),
    ])

    # Pandas grouped map UDF — pure Python, no JVM calls
    @F.pandas_udf(result_schema, F.PandasUDFType.GROUPED_MAP)
    def ols_per_ticker(pdf: pd.DataFrame) -> pd.DataFrame:
        ticker = pdf["ticker"].iloc[0]
        x = pdf["overall_sentiment_score"].values
        y = pdf["return_1h"].values

        # Fallback row if something goes wrong
        empty = pd.DataFrame([{
            "ticker": ticker, "slope": None, "intercept": None,
            "r_val": None, "p_val": None, "se": None,
            "r_squared": None, "beta_significant": 0,
        }])

        if len(x) < MIN_ARTICLES_FOR_OLS:
            return empty

        try:
            slope, intercept, r_val, p_val, se = stats.linregress(x, y)
            r_squared = float(r_val ** 2)
            beta_significant = int(p_val < 0.05) if p_val == p_val else 0  # handles nan

            return pd.DataFrame([{
                "ticker"          : ticker,
                "slope"           : float(slope),
                "intercept"       : float(intercept),
                "r_val"           : float(r_val),
                "p_val"           : float(p_val),
                "se"              : float(se),
                "r_squared"       : float(r_squared),
                "beta_significant": beta_significant,
            }])
        except Exception:
            return empty

    # Run OLS per ticker partition — replaces the Python for loop + lr.fit()
    ols_df = filtered.groupby("ticker").apply(ols_per_ticker)

    ticker_df = ticker_df.join(ols_df, on="ticker", how="left")

    return ticker_df

def vol_per_ticker_and_15_min(df):
    """
    Aggregates news volume and sentiment metrics per ticker per 15-minute window, with rolling z-score spike detection.

    Groups articles by ticker and 15-minute window to compute news count, average sentiment,
    average return/volatility, and abnormal move counts. Then calculates a rolling mean and
    standard deviation over the last 20 windows to derive a volume z-score and spike flag.

    Args:
        df: Spark DataFrame containing ticker, time_published_rounded_to_next_15_mins,
            article_id, overall_sentiment_score, abs_return_1h, rolling_volatility_1h,
            abnormal_move_flag, and extreme_move_flag columns

    Returns:
        Original Spark DataFrame (note: the vol_per_ticker aggregation is computed but
        the join result is not returned — returns df unchanged)
    """
    VOLUME_SPIKE_ZSCORE      =  2.0    # rolling z-score threshold for spike flag
    VOLUME_ROLLING_WINDOW    =  20     # rolling window size (# of 15-min buckets)

    from pyspark.sql.functions import col, mean, count, sum as spark_sum

    vol_per_ticker = (
        df.groupBy(
            "ticker",
            "time_published_rounded_to_next_15_mins"
        ).agg(
            count("article_id").alias("news_count"),
            mean("overall_sentiment_score").alias("avg_sentiment"),
            mean("abs_return_1h").alias("avg_abs_ret_1h"),
            mean("rolling_volatility_1h").alias("avg_volatility_1h"),
            spark_sum(col("abnormal_move_flag").cast("int")).alias("n_abnormal"),
            spark_sum(col("extreme_move_flag").cast("int")).alias("n_extreme")
        )
    )

    from pyspark.sql.window import Window
    from pyspark.sql.functions import col, mean, stddev, when

    # Define rolling window per ticker, ordered by your time column (e.g., 'window_15m')
    w = (
        Window.partitionBy("ticker")
        .orderBy("time_published_rounded_to_next_15_mins")
        .rowsBetween(-(VOLUME_ROLLING_WINDOW-1), 0)
    )

    # Rolling mean and std
    vol_per_ticker = vol_per_ticker.withColumn(
        "vol_rolling_mean", mean("news_count").over(w)
    ).withColumn(
        "vol_rolling_std", stddev("news_count").over(w)
    )

    # Replace 0 std with null (np.nan equivalent)
    vol_per_ticker = vol_per_ticker.withColumn(
        "vol_rolling_std",
        when(col("vol_rolling_std") == 0, None).otherwise(col("vol_rolling_std"))
    )

    # Z-score
    vol_per_ticker = vol_per_ticker.withColumn(
        "vol_zscore",
        (col("news_count") - col("vol_rolling_mean")) / col("vol_rolling_std")
    )

    # Spike flag
    vol_per_ticker = vol_per_ticker.withColumn(
        "vol_spike_flag",
        when(col("vol_zscore") >= VOLUME_SPIKE_ZSCORE, 1).otherwise(0)
    )

    # Join to your grouped ticker dataframe
    df_and_vol_per_ticker = df.join(vol_per_ticker, on=["ticker","time_published_rounded_to_next_15_mins"] , how="left")

    return df
