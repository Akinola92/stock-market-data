from pyspark.sql.functions import col, floor, from_unixtime, unix_timestamp
from pyspark.sql import DataFrame

def add_missing_columns(df, expected_columns):
    """
    Adds any missing expected columns as null to prevent errors when the API omits them.

    Args:
        df: Spark DataFrame to check for missing columns
        expected_columns: Dictionary mapping column names to their expected data types (e.g. {"ticker.day.c": "double"})

    Returns:
        Spark DataFrame with all expected columns present, missing ones filled with null cast to the specified type
    """
    from pyspark.sql.functions import lit
    for column, dtype in expected_columns.items():
        if column not in df.columns:
            print(f"Column '{column}' not found in data — adding as null {dtype}")
            df = df.withColumn(column, lit(None).cast(dtype))
    return df

# Define all columns you expect from the API with their types
EXPECTED_COLUMNS = {
    "ticker.day.c": "double",
    "ticker.day.dv": "double",
    "ticker.day.h": "double",
    "ticker.day.l": "double",
    "ticker.day.o": "double",
    "ticker.day.v": "double",
    "ticker.day.vw": "double",
    "ticker.min.av": "double",
    "ticker.min.c": "double",
    "ticker.min.dav": "double",
    "ticker.min.dv": "double",
    "ticker.min.h": "double",
    "ticker.min.l": "double",
    "ticker.min.n": "long",
    "ticker.min.o": "double",
    "ticker.min.t": "long",
    "ticker.min.v": "double",
    "ticker.min.vw": "double",
    "ticker.prevDay.c": "double",
    "ticker.prevDay.h": "double",
    "ticker.prevDay.l": "double",
    "ticker.prevDay.o": "double",
    "ticker.prevDay.v": "double",
    "ticker.prevDay.vw": "double",
    "ticker.ticker": "string",
    "ticker.todaysChange": "double",
    "ticker.todaysChangePerc": "double",
    "ticker.updated": "long",
}


def rename_columns(df):
    """
    Renames raw API field names to human-readable column names for the silver layer.

    Args:
        df: Spark DataFrame with raw bronze column names

    Returns:
        Spark DataFrame with renamed columns
    """
    df = df.withColumnRenamed("last_minute.open" , "recent_min_opening_price") \
         .withColumnRenamed("last_minute.close","recent_min_closing_price") \
         .withColumnRenamed("last_minute.high","recent_min_highest_price") \
         .withColumnRenamed("last_minute.low","recent_min_lowest_price") \
         .withColumnRenamed("last_minute.last_updated","recent_min_updated_datetime") \
         .withColumnRenamed("last_minute.transactions","recent_min_transactions") \
         .withColumnRenamed("last_minute.volume","recent_min_volume_traded") \
         .withColumnRenamed("session.change","todays_price_change") \
         .withColumnRenamed("session.last_updated","todays_updated_datetime") \
         .withColumnRenamed("session.change_percent","todays_change_percent") \
         .withColumnRenamed("session.open","todays_opening_price") \
         .withColumnRenamed("session.close","todays_closing_price") \
         .withColumnRenamed("session.high","todays_highest_price") \
         .withColumnRenamed("session.low","todays_lowest_price") \
         .withColumnRenamed("session.volume","todays_volume_traded") \
         .withColumnRenamed("session.previous_close","yesterdays_closing_price")

    return df

def select_needed_columns(df):
    """
    Selects the subset of columns required for the silver layer table.

    Args:
        df: Spark DataFrame containing all renamed silver columns

    Returns:
        Spark DataFrame with only the required silver layer columns
    """
    df = df.select("yesterdays_closing_price", "ticker","market_status","name", "recent_min_opening_price","recent_min_closing_price" , "recent_min_highest_price", "recent_min_lowest_price", "recent_min_updated_datetime" , "recent_min_transactions" , "recent_min_volume_traded", "todays_price_change" , "todays_updated_datetime" , "todays_change_percent" , "todays_opening_price",  "todays_closing_price", "todays_highest_price" , "todays_lowest_price" , "todays_volume_traded" , "ingestion_date")
    return df

def convert_time_col_to_datetime_format(df, column_name):
    """
    Converts a nanosecond epoch timestamp column to a Spark timestamp.

    Args:
        df: Spark DataFrame containing the column to convert
        column_name: Name of the column holding nanosecond epoch values

    Returns:
        Spark DataFrame with the specified column cast to timestamp
    """
    from pyspark.sql.functions import col, floor, from_unixtime, unix_timestamp
    df = df.withColumn(column_name,  from_unixtime(col(column_name) / 1_000_000_000).cast("timestamp"))
    return df

def add_rounded_datetime_column(df: DataFrame, input_col: str, output_col: str = "rounded_datetime") -> DataFrame:
    """
    Adds a column with timestamps rounded down to the nearest 15-minute boundary.

    Args:
        df: Spark DataFrame containing the input timestamp column
        input_col: Name of the column to round
        output_col: Name for the new rounded timestamp column (default: "rounded_datetime")

    Returns:
        Spark DataFrame with the additional rounded timestamp column
    """
    from pyspark.sql.functions import col, floor, from_unixtime, unix_timestamp

    return df.withColumn(
        output_col,
        from_unixtime(
            floor(unix_timestamp(col(input_col)) / (15 * 60)) * (15 * 60)
        ).cast("timestamp")
    )

def ingest_bronze_data(bronze_tbl):
    """
    Reads all records from a bronze Delta table.

    Args:
        bronze_tbl: Fully qualified table name in the format "catalog.schema.table"

    Returns:
        Spark DataFrame containing all rows from the bronze table
    """
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    bronze_df = spark.sql(f"SELECT * FROM {bronze_tbl}")

    return bronze_df

def ingest_SQL_tbl(tbl_name):
    """
    Reads all records from a Unity Catalog table by name.

    Args:
        tbl_name: Fully qualified table name in the format "catalog.schema.table"

    Returns:
        Spark DataFrame containing all rows from the table
    """
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    df = spark.sql(f"SELECT * FROM {tbl_name}")

    return df






def add_price_1_hour_ago(df: DataFrame, timestamp_col: str, price_col: str, ticker_col: str = "ticker") -> DataFrame:
    """
    Self-joins the DataFrame to look up the closing price 1 hour in the past for each ticker/timestamp.

    Args:
        df: Spark DataFrame containing price and timestamp data
        timestamp_col: Name of the timestamp column to use for the time offset join
        price_col: Name of the price column to retrieve from 1 hour ago
        ticker_col: Name of the ticker column (default: "ticker")

    Returns:
        Spark DataFrame with an additional price_1_hour_ago column
    """
    from pyspark.sql.functions import expr

    df_current = df.alias("current")
    df_lagged = df.alias("lagged")

    return (
        df_current.join(
            df_lagged,
            on=(
                (col(f"current.{ticker_col}") == col(f"lagged.{ticker_col}")) &
                (col(f"current.{timestamp_col}") == col(f"lagged.{timestamp_col}") + expr("INTERVAL 1 HOUR"))
            ),
            how="left"
        )
        .select(
            col(f"current.*"),  # all original columns
            col(f"lagged.{price_col}").alias("price_1_hour_ago")
        )
    )

def one_hour_ago_return(df: DataFrame, starting_price_col: str, col_1h_ago_price_col: str) -> DataFrame:
    """
    Calculates the percentage return of the current price relative to the price 1 hour ago.

    Args:
        df: Spark DataFrame containing current and historical price columns
        starting_price_col: Name of the column holding the current price
        col_1h_ago_price_col: Name of the column holding the price from 1 hour ago

    Returns:
        Spark DataFrame with an additional 1h_ago_return column
    """
    from pyspark.sql.functions import col
    from pyspark.sql import functions as F

    safe_denominator = F.when(F.col(f"{col_1h_ago_price_col}") == 0, F.lit(None)).otherwise(
        F.col(f"{col_1h_ago_price_col}")
    )
    df = df.withColumn("1h_ago_return" , (( col(f"{col_1h_ago_price_col}") - col(f"{starting_price_col}") ) / col(f"{starting_price_col}") ))

    return df



def price_lookforward(
    df: DataFrame,
    lookforward_minutes: int,
    timestamp_col: str = "recent_min_updated_datetime_15_min_rounded",
    price_col: str = "recent_min_closing_price",
    ticker_col: str = "ticker"
) -> DataFrame:
    """
    Looks up the average closing price N minutes in the future and computes the percentage return.

    Joins the DataFrame to a per-ticker/timestamp average of the future price window,
    then calculates the percentage change from the current price. Returns null for rows
    where the future window does not yet exist.

    Args:
        df: Spark DataFrame containing price and timestamp data
        lookforward_minutes: Number of minutes to look forward
        timestamp_col: Name of the rounded timestamp column used for joining (default: "recent_min_updated_datetime_15_min_rounded")
        price_col: Name of the closing price column (default: "recent_min_closing_price")
        ticker_col: Name of the ticker column (default: "ticker")

    Returns:
        Spark DataFrame with additional closing_price_{N}m_after and return_{N}m_after columns
    """
    from pyspark.sql.functions import col, avg, expr
    from pyspark.sql.window import Window

    # ── 1. Build the lookforward reference — average price per ticker + window ──
    # (average handles multiple entries in the future window, consistent with lookback approach)
    df_future_avg = df.groupBy(ticker_col, timestamp_col) \
        .agg(avg(price_col).alias("_future_avg_price"))

    # ── 2. Join current rows to the future window's average ───────────────────
    df_current = df.alias("current")
    df_future  = df_future_avg.alias("future")

    interval_expr       = f"INTERVAL {lookforward_minutes} MINUTES"
    future_price_col    = f"closing_price_{lookforward_minutes}m_after"
    pct_change_col      = f"return_{lookforward_minutes}m_after"

    return (
        df_current.join(
            df_future,
            on=(
                (col(f"current.{ticker_col}") == col(f"future.{ticker_col}")) &
                (col(f"current.{timestamp_col}") + expr(interval_expr) == col(f"future.{timestamp_col}"))
            ),
            how="left"  # ── left join naturally returns null if future window doesn't exist
        )
        .select(
            col("current.*"),

            # Future average price — null if that window doesn't exist yet
            col("future._future_avg_price").alias(future_price_col),

            # % change — null safe, will return null if future price is null
            (
                (col("future._future_avg_price") - col(f"current.{price_col}")) /
                col(f"current.{price_col}")
            ).alias(pct_change_col)
        )
    )


def abs_return_1h(df: DataFrame, return_1h_col: str) -> DataFrame:
    """
    Adds a column containing the absolute value of the 1-hour return.

    Args:
        df: Spark DataFrame containing the 1-hour return column
        return_1h_col: Name of the column holding the 1-hour percentage return

    Returns:
        Spark DataFrame with an additional abs_return_1h column
    """
    from pyspark.sql.functions import col, abs

    df = df.withColumn(f"abs_return_1h", abs(col(f"{return_1h_col}")))

    return df

def rolling_avg_1h_move(df: DataFrame) -> DataFrame:
    """
    Calculates the rolling average of the absolute 1-hour return per ticker over a 20-day window.

    Args:
        df: Spark DataFrame containing abs_return_1h and a timestamp column

    Returns:
        Spark DataFrame with an additional rolling_avg_1h_move column
    """
    from pyspark.sql.functions import lag, col,lead
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    rolling_window_size = 20 * 26  ### <<< NEEDS ADJUSTING

    timestamp_col = "todays_updated_datetime" if "todays_updated_datetime" in df.columns else "updated_datetime"

    # Rolling 20-day window per stock
    rolling_window = (
        Window
        .partitionBy("ticker")
        .orderBy(timestamp_col)
        .rowsBetween(-rolling_window_size + 1, 0)
    )

    df = df.withColumn(
        "rolling_avg_1h_move",
        F.avg("abs_return_1h").over(rolling_window)
    )

    return df


def rolling_volatility_1h(df: DataFrame) -> DataFrame:
    """
    Calculates the rolling standard deviation of the absolute 1-hour return per ticker over a 20-day window.

    Args:
        df: Spark DataFrame containing abs_return_1h and a timestamp column

    Returns:
        Spark DataFrame with an additional rolling_volatility_1h column
    """
    from pyspark.sql.functions import lag, col,lead
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    rolling_window_size = 20 * 26  ### <<< NEEDS ADJUSTING TO MAKE ACCURATE

    timestamp_col = "todays_updated_datetime" if "todays_updated_datetime" in df.columns else "updated_datetime"

    # Rolling 20-day window per stock
    rolling_window = (
        Window
        .partitionBy("ticker")
        .orderBy(timestamp_col)
        .rowsBetween(-rolling_window_size + 1, 0)
    )

    df = df.withColumn(
        "rolling_volatility_1h",
        F.stddev("abs_return_1h").over(rolling_window)
    )

    return df

def move_z_score(df:DataFrame) -> DataFrame:
    """
    Calculates the z-score of the 60-minute return relative to rolling volatility.

    Returns null when rolling_volatility_1h is zero to avoid division errors.

    Args:
        df: Spark DataFrame containing return_60m_after and rolling_volatility_1h columns

    Returns:
        Spark DataFrame with an additional move_z_score column
    """
    import pyspark.sql.functions as F
    safe_volatility = F.when(F.col("rolling_volatility_1h") == 0, F.lit(None)).otherwise(
        F.col("rolling_volatility_1h")
    )
    df = df.withColumn("move_z_score", F.col("return_60m_after") / safe_volatility)
    return df



def abnormal_move_flag(df:DataFrame, z_score_threshold: float = 2.0) -> DataFrame:
    """
    Classifies price moves as Extreme, Abnormal, Elevated, or Normal based on z-score thresholds.

    Args:
        df: Spark DataFrame containing a move_z_score column
        z_score_threshold: Z-score threshold above which a move is flagged as abnormal (default: 2.0)

    Returns:
        Spark DataFrame with additional abnormal_move_flag and abnormal_move_desc columns
    """
    import pyspark.sql.functions as F
    df = df.withColumn("abnormal_move_flag", F.when(F.abs(F.col("move_z_score")) > z_score_threshold, 1).otherwise(0))
    df = df.withColumn("abnormal_move_desc", F.when(F.col("move_z_score").isNull(), "Not enough history")
                                            .when(F.abs(F.col("move_z_score")) >= 3, "Extreme")
                                            .when(F.abs(F.col("move_z_score")) >= 2, "Abnormal")
                                            .when(F.abs(F.col("move_z_score")) >= 1, "Elevated")
                                            .otherwise("Normal"))

    return df




def update_silver_delta_tbl(df, target_table, merge_col):
    """
    Writes or merges a DataFrame into a Silver Delta table, creating it if it doesn't exist.

    On first run the table is created via append. On subsequent runs a merge is performed,
    inserting only new rows matched on the provided merge column and ticker. Missing columns
    are added as null to prevent schema mismatch errors.

    Args:
        df: Spark DataFrame to write
        target_table: Fully qualified table name in the format "catalog.schema.table"
        merge_col: Column name to use as the primary merge key alongside ticker

    Raises:
        Exception: If the write or merge operation fails
    """
    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()

    target_schema = ".".join(target_table.split(".")[:-1])
    # Use a UC table so storage auth is handled by Unity Catalog.
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")

    print("Attempting to write to Data Lake...")

    try:
        if not spark.catalog.tableExists(target_table):
            # Initialize the target table on first run.

            print(f"Table {target_table} does not exist. Creating new table and writing data.")
            df.write.format("delta").mode("append").saveAsTable(target_table)
        else:
            from delta.tables import DeltaTable

            # Align source schema to target: add any missing columns as null so the
            # merge doesn't fail on schema mismatches (e.g. ticker.day.dv absent in API response).

            print(f"Table {target_table} already exists. Merging new data with existing table.")
            target_columns = [f.name for f in spark.table(target_table).schema.fields]
            source_columns = df.columns
            for col in target_columns:
                if col not in source_columns:
                    df = df.withColumn(col, F.lit(None).cast("string"))

            merge_condition = (
                f"target.`{merge_col}` = source.`{merge_col}` "
                f"AND target.`ticker` = source.`ticker`"
            )

            (
                DeltaTable.forName(spark, target_table)
                .alias("target")
                .merge(df.alias("source"), merge_condition)
                .whenNotMatchedInsertAll()
                .execute()
            )

        print("Data successfully written to Silver Delta Table.")

        df.show()
    except Exception as e:
        raise Exception(f"Failed to write data to {target_table}: {e}") from e
