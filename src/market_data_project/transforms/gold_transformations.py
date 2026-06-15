def load_table(df):
    """
    Loads a Unity Catalog table by name and returns it as a Spark DataFrame.

    Args:
        df: Fully qualified table name in the format "catalog.schema.table"

    Returns:
        Spark DataFrame containing all rows from the specified table
    """
    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession

    print("Loading the silver data...")

    spark = SparkSession.builder.getOrCreate()

    tbl = spark.sql(f"select * from {df}")

    return tbl

def convert_datetime_col_to_date(df, dateime_col):
    """
    Casts a datetime column to date format and adds it as a new column.

    Args:
        df: Spark DataFrame containing the datetime column
        dateime_col: Name of the datetime column to convert

    Returns:
        Spark DataFrame with an additional date_format_{dateime_col} column cast to date type
    """
    from pyspark.sql.functions import col
    print(f"Converting {dateime_col} from datetime to date format...")

    df = df.withColumn(f"date_format_{dateime_col}", col(f"{dateime_col}").cast("date"))
    return df

def create_daily_rank_col(df):
    """
    Adds a daily rank column that numbers records per ticker per day, with rank 1 being the most recent.

    Args:
        df: Spark DataFrame containing ticker and ingestion_date columns,
            with date_format_ingestion_date already present

    Returns:
        Spark DataFrame with an additional daily_rank column
    """
    from pyspark.sql.functions import row_number, to_date, col
    from pyspark.sql.window import Window

    print("Creating daily rank column to identify the most recent record for each ticker and ingestion date...")

    window_spec = Window.partitionBy("ticker", col("date_format_ingestion_date")).orderBy(col("ingestion_date").desc())

    df = df.withColumn("daily_rank", row_number().over(window_spec))

    return df

def n_day_prior_closing_price(df, n, closing_price_col, date_col):
    """
    Adds a column containing the closing price from N trading days ago per ticker.

    Args:
        df: Spark DataFrame containing ticker, closing price, and date columns
        n: Number of days to look back
        closing_price_col: Name of the closing price column
        date_col: Name of the date column used to order the window

    Returns:
        Spark DataFrame with an additional days_prior_closing_price_{n} column
    """
    from pyspark.sql.functions import lag, col
    from pyspark.sql.window import Window

    print(f"Calculating {n}-day prior closing price...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}")

    df = df.withColumn(f"days_prior_closing_price_{n}", lag(col(f"{closing_price_col}"), n, 0).over(window_spec))

    return df

def n_day_window_average_volume_traded(df, n, volume_column, date_col):
    """
    Adds a column containing the rolling N-day average volume traded per ticker.

    Args:
        df: Spark DataFrame containing ticker, volume, and date columns
        n: Rolling window size in days
        volume_column: Name of the volume column to average
        date_col: Name of the date column used to order the window

    Returns:
        Spark DataFrame with an additional {n}_days_average_volume_traded column rounded to 2 decimal places
    """
    from pyspark.sql.functions import lag, col, avg, round
    from pyspark.sql.window import Window

    print(f"Calculating {n}-day window average volume traded...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}").rowsBetween(-(n - 1), Window.currentRow)

    df = df.withColumn(f"{n}_days_average_volume_traded", round(avg(col(f"{volume_column}")).over(window_spec), 2))

    return df


def n_day_window_average_closing_price(df, n, closing_price_column, date_col):
    """
    Adds a column containing the rolling N-day average closing price per ticker.

    Args:
        df: Spark DataFrame containing ticker, closing price, and date columns
        n: Rolling window size in days
        closing_price_column: Name of the closing price column to average
        date_col: Name of the date column used to order the window

    Returns:
        Spark DataFrame with an additional {n}_days_average_closing_price column rounded to 2 decimal places
    """
    from pyspark.sql.functions import lag, col, avg, round
    from pyspark.sql.window import Window

    print(f"Calculating {n}-day window average closing price...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}").rowsBetween(-(n - 1), Window.currentRow)

    df = df.withColumn(f"{n}_days_average_closing_price", round(avg(col(f"{closing_price_column}")).over(window_spec), 2))

    return df

def filter_silver_df_for_daily_rank_eq_1(df):
    """
    Filters the DataFrame to keep only the most recent record per ticker per day (daily_rank == 1).

    Args:
        df: Spark DataFrame containing a daily_rank column

    Returns:
        Spark DataFrame with only the top-ranked row per ticker per ingestion date
    """
    from pyspark.sql.functions import col

    print("Filtering Silver DataFrame for daily_rank = 1 to get the most recent record for each ticker and ingestion date...")

    filtered_df = df.filter(col("daily_rank") == 1)

    return filtered_df


def n_day_rolling_volatility(
    df,
    n,
    date_col,
    closing_price_col="recent_closing_price",
    previous_day_closing_price_col="previous_day_closing_price",
):
    """
    Adds a column containing the N-day rolling volatility of daily returns per ticker.

    Volatility is calculated as the standard deviation of (closing_price - previous_day_closing_price)
    / previous_day_closing_price over the rolling window.

    Args:
        df: Spark DataFrame containing ticker, closing price, previous day closing price, and date columns
        n: Rolling window size in days
        date_col: Name of the date column used to order the window
        closing_price_col: Name of the current closing price column (default: "recent_closing_price")
        previous_day_closing_price_col: Name of the previous day closing price column (default: "previous_day_closing_price")

    Returns:
        Spark DataFrame with an additional {n}_days_rolling_volatility column
    """
    from pyspark.sql.functions import lag, col, avg, round, stddev
    from pyspark.sql.window import Window

    print(f"Calculating {n}-day rolling volatility...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}").rowsBetween(-n, Window.currentRow)

    df = df.withColumn(
        f"{n}_days_rolling_volatility",
        stddev(
            (col(f"{closing_price_col}") - col(f"{previous_day_closing_price_col}"))
            / col(f"{previous_day_closing_price_col}")
        ).over(window_spec),
    )

    return df


def average_volume_traded(df, volume_column, date_col):
    """
    Adds a column containing the all-time average volume traded per ticker.

    Args:
        df: Spark DataFrame containing ticker, volume, and date columns
        volume_column: Name of the volume column to average
        date_col: Name of the date column used to order the window

    Returns:
        Spark DataFrame with an additional average_volume_traded column rounded to 2 decimal places
    """
    from pyspark.sql.functions import col, avg, round
    from pyspark.sql.window import Window

    print(f"Calculating {volume_column} average over entire history...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}").rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

    df = df.withColumn(f"average_volume_traded", round(avg(col(f"{volume_column}")).over(window_spec), 2))

    return df

def overall_average_closing_price(df, closing_price_column, date_col):
    """
    Adds a column containing the all-time average closing price per ticker.

    Args:
        df: Spark DataFrame containing ticker, closing price, and date columns
        closing_price_column: Name of the closing price column to average
        date_col: Name of the date column used to order the window

    Returns:
        Spark DataFrame with an additional overall_average_closing_price column rounded to 2 decimal places
    """
    from pyspark.sql.functions import col, avg, round
    from pyspark.sql.window import Window

    print(f"Calculating {closing_price_column} average over entire history...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}").rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

    df = df.withColumn(f"overall_average_closing_price", round(avg(col(f"{closing_price_column}")).over(window_spec), 2))

    return df

def relative_volume(df, vol_column):
    """
    Adds a column containing the relative volume, calculated as today's volume divided by the all-time average.

    Requires average_volume_traded to already be present in the DataFrame.

    Args:
        df: Spark DataFrame containing the volume column and average_volume_traded
        vol_column: Name of the current volume column

    Returns:
        Spark DataFrame with an additional relative_volume column
    """
    from pyspark.sql.functions import col, round

    print("Calculating relative volume...")

    df = df.withColumn(f"relative_volume", col(f"{vol_column}") / col("average_volume_traded"))

    return df

def overnight_price_gap(df, todays_opening_price_column, previous_day_closing_price_column):
    """
    Adds a column containing the overnight price gap as a percentage of the previous day's close.

    Args:
        df: Spark DataFrame containing today's opening price and yesterday's closing price columns
        todays_opening_price_column: Name of today's opening price column
        previous_day_closing_price_column: Name of the previous day's closing price column

    Returns:
        Spark DataFrame with an additional overnight_price_gap_pct column
    """
    from pyspark.sql.functions import col, round

    print("Calculating overnight price gap percentage...")

    df = df.withColumn(f"overnight_price_gap_pct", ((col(f"{todays_opening_price_column}") - col(f"{previous_day_closing_price_column}")) / col(f"{previous_day_closing_price_column}")) * 100)

    return df


def daily_Amihud_Illiquidity_Ratio(df, opening_price_col, closing_price_col, volume_column):
    """
    Adds a column containing the daily Amihud Illiquidity Ratio per ticker.

    Calculated as the absolute daily price return divided by trading volume:
    (closing_price - opening_price) / opening_price / volume.

    Args:
        df: Spark DataFrame containing opening price, closing price, and volume columns
        opening_price_col: Name of the opening price column
        closing_price_col: Name of the closing price column
        volume_column: Name of the trading volume column

    Returns:
        Spark DataFrame with an additional daily_Amihud_Illiquidity_Ratio column
    """
    from pyspark.sql.functions import col, round

    print("Calculating daily Amihud Illiquidity Ratio...")

    df = df.withColumn("daily_Amihud_Illiquidity_Ratio", ((col(f"{closing_price_col}") - col(f"{opening_price_col}")) / col(f"{opening_price_col}")) / col(f"{volume_column}"))

    return df

def daily_Amihud_Illiquidity_Ratio_rank(df):
    """
    Adds a column ranking each row by its Amihud Illiquidity Ratio within each ticker, highest first.

    Args:
        df: Spark DataFrame containing a daily_Amihud_Illiquidity_Ratio column and a ticker column

    Returns:
        Spark DataFrame with an additional illiquidity_rank column
    """
    from pyspark.sql.functions import col, row_number
    from pyspark.sql.window import Window

    print("Calculating daily Amihud Illiquidity Ratio rank...")

    window_spec = Window.partitionBy("ticker").orderBy(col("daily_Amihud_Illiquidity_Ratio").desc())

    df = df.withColumn("illiquidity_rank", row_number().over(window_spec))

    return df

def daily_return_pct(df, todays_closing_price_col, previous_day_closing_price_col):
    """
    Adds a column containing the daily percentage return relative to the previous day's closing price.

    Args:
        df: Spark DataFrame containing today's and yesterday's closing price columns
        todays_closing_price_col: Name of today's closing price column
        previous_day_closing_price_col: Name of the previous day's closing price column

    Returns:
        Spark DataFrame with an additional daily_return_pct column
    """
    from pyspark.sql.functions import col, round
    from pyspark.sql.window import Window

    print("Calculating daily return percentage...")

    df = df.withColumn("daily_return_pct", ((col(f"{todays_closing_price_col}") - col(f"{previous_day_closing_price_col}")) / col(f"{previous_day_closing_price_col}")) * 100)

    return df



def select_columns_for_multi_ticker_gold_fact_table(df):
    """
    Selects the standard set of columns for the multi-ticker gold fact table.

    Args:
        df: Spark DataFrame containing all computed gold layer columns

    Returns:
        Spark DataFrame with only the columns required for the gold fact table
    """
    df = df.select("ingestion_date", \
                   "date_format_ingestion_date", \
                   "ticker", \
                   "todays_closing_price", \
                   "todays_opening_price", \
                   "todays_highest_price", \
                   "todays_lowest_price", \
                   "todays_volume_traded", \
                   #"todays_volume_including_fractional_shares", \
                   #"todays_volume_weighted_average_price", \
                   "yesterdays_closing_price", \
                   "daily_Amihud_Illiquidity_Ratio", \
                   "illiquidity_rank", \
                   "daily_return_pct", \
                   "overall_average_closing_price", \
                   "2_days_average_closing_price", \
                   "3_days_average_closing_price", \
                   "4_days_average_closing_price", \
                   "5_days_average_closing_price", \
                   "average_volume_traded", \
                   "2_days_average_volume_traded", \
                   "3_days_average_volume_traded", \
                   "4_days_average_volume_traded", \
                   "5_days_average_volume_traded", \
                   "3_days_rolling_volatility", \
                   "4_days_rolling_volatility", \
                   "5_days_rolling_volatility", \
                   "relative_volume", \
                   "overnight_price_gap_pct")

    return df



def load_data_into_multi_ticker_gold_daily_fact_table(df, catalog):
    """
    Writes or merges a DataFrame into the multi-ticker gold daily fact Delta table.

    Creates the gold schema if it does not exist. On first run the table is created via append.
    On subsequent runs a merge is performed, updating existing rows and inserting new ones,
    matched on date_format_ingestion_date and ticker.

    Args:
        df: Spark DataFrame to write to the gold fact table
        catalog: Unity Catalog name where the gold schema and table reside

    Raises:
        Exception: If the write or merge operation fails
    """
    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()

    # Create Gold schema if it doesn't exist
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")


    gold_fact_table = f"{catalog}.gold.fact_daily_stock_market_multi_ticker"

    print("transformed silver table:")

    df.show()
    print("")


    ## Load attempt
    try:
        if not spark.catalog.tableExists(gold_fact_table):
            # Initialize the target table on first run.

            print(f"Table {gold_fact_table} does not exist. Creating new table and writing data.")
            print("")
            df.write.format("delta").mode("append").saveAsTable(gold_fact_table)
        else:
            from delta.tables import DeltaTable

            # Align source schema to target: add any missing columns as null so the
            # merge doesn't fail on schema mismatches (e.g. ticker.day.dv absent in API response).

            print(f"Table {gold_fact_table} already exists. Merging new data with existing table.")
            print("")
            target_columns = [f.name for f in spark.table(gold_fact_table).schema.fields]
            source_columns = df.columns
            for col in target_columns:
                if col not in source_columns:
                    df = df.withColumn(col, F.lit(None).cast("string"))

            merge_condition = (
                "target.`date_format_ingestion_date` = source.`date_format_ingestion_date` "
                "AND target.`ticker` = source.`ticker`"
            )

            (
                DeltaTable.forName(spark, gold_fact_table)
                .alias("target")
                .merge(df.alias("source"), merge_condition)
                .whenNotMatchedInsertAll()
                .whenMatchedUpdateAll()
                .execute()
            )
            print("Data successfully written to Gold Delta Table.")
            print("")
            # display(df)
            df.show()

    except Exception as e:
        raise Exception(f"Failed to write data to {gold_fact_table}: {e}") from e
