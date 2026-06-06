from pyspark.sql.functions import col, floor, from_unixtime, unix_timestamp
from pyspark.sql import DataFrame

def add_missing_columns(df, expected_columns):
    """Add any missing columns as null to avoid errors when API doesn't return them."""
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
    df = df.select("yesterdays_closing_price", "ticker","market_status","name", "recent_min_opening_price","recent_min_closing_price" , "recent_min_highest_price", "recent_min_lowest_price", "recent_min_updated_datetime" , "recent_min_transactions" , "recent_min_volume_traded", "todays_price_change" , "todays_updated_datetime" , "todays_change_percent" , "todays_opening_price",  "todays_closing_price", "todays_highest_price" , "todays_lowest_price" , "todays_volume_traded" , "ingestion_date")
    return df

def convert_time_col_to_datetime_format(df, column_name):
    from pyspark.sql.functions import col, floor, from_unixtime, unix_timestamp
    df = df.withColumn(column_name,  from_unixtime(col(column_name) / 1_000_000_000).cast("timestamp"))
    return df

def add_rounded_datetime_column(df: DataFrame, input_col: str, output_col: str = "rounded_datetime") -> DataFrame:
    from pyspark.sql.functions import col, floor, from_unixtime, unix_timestamp

    return df.withColumn(
        output_col,
        from_unixtime(
            floor(unix_timestamp(col(input_col)) / (15 * 60)) * (15 * 60)
        ).cast("timestamp")
    )

def ingest_bronze_data(bronze_tbl):

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    bronze_df = spark.sql(f"SELECT * FROM {bronze_tbl}")

    return bronze_df

def ingest_SQL_tbl(tbl_name):

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    df = spark.sql(f"SELECT * FROM {tbl_name}")

    return df



def stock_market_bronze_to_silver_transformations(bronze_df):

    from pyspark.sql.functions import when, col, trim , from_unixtime

    print("Performing transformations on bronze data to prepare for silver layer...")

    bronze_df = add_missing_columns(bronze_df, EXPECTED_COLUMNS)

    # Rename columns
    bronze_df_cols_renamed = bronze_df.withColumnRenamed("ticker.day.c" , "recent_closing_price") \
    .withColumnRenamed("ticker.day.dv", "recent_volume_including_fractional_shares") \
    .withColumnRenamed("ticker.day.h" , "recent_highest_price") \
    .withColumnRenamed("ticker.day.l" , "recent_lowest_price") \
    .withColumnRenamed("ticker.day.o" , "recent_opening_price") \
    .withColumnRenamed("ticker.day.v" , "recent_volume_traded") \
    .withColumnRenamed("ticker.day.vw" , "recent_volume_weighted_average_price") \
    .withColumnRenamed("ticker.day.o" , "recent_opening_price") \
    .withColumnRenamed("ticker.min.av" , "nearest_min_accumulated_volume") \
    .withColumnRenamed("ticker.min.c" , "nearest_min_closing_price") \
    .withColumnRenamed("ticker.min.dav" , "nearest_min_accumulated_volume_including_fractional_shares") \
    .withColumnRenamed("ticker.min.dv", "nearest_min_volume_including_fractional_shares") \
    .withColumnRenamed("ticker.min.h" , "nearest_min_highest_price") \
    .withColumnRenamed("ticker.min.l" , "nearest_min_lowest_price") \
    .withColumnRenamed("ticker.min.n" , "nearest_min_number_of_transactions") \
    .withColumnRenamed("ticker.min.o" , "nearest_min_opening_price") \
    .withColumnRenamed("ticker.min.t" , "nearest_min_timestamp_at_the_start_of_the_aggregated_window") \
    .withColumnRenamed("ticker.min.v" , "nearest_min_vol_traded_in_time_period") \
    .withColumnRenamed("ticker.min.vw" , "nearest_min_vol_weighted_average_price") \
    .withColumnRenamed("ticker.prevDay.c" , "previous_day_closing_price") \
    .withColumnRenamed("ticker.prevDay.h" , "previous_day_highest_price") \
    .withColumnRenamed("ticker.prevDay.l" , "previous_day_lowest_price") \
    .withColumnRenamed("ticker.prevDay.o" , "previous_day_opening_price") \
    .withColumnRenamed("ticker.prevDay.v" , "previous_day_trading_volume") \
    .withColumnRenamed("ticker.prevDay.vw" , "previous_day_volume_weight_average_price") \
    .withColumnRenamed("ticker.ticker" , "ticker") \
    .withColumnRenamed("ticker.todaysChange" , "todays_change") \
    .withColumnRenamed("ticker.todaysChangePerc" , "todaysChangePerc") \
    .withColumnRenamed("ticker.updated" , "updated_datetime") 

    ## Add column indicating the row reports within or outside trading hours
    ## bronze_table_column_added = bronze_df_cols_renamed.withColumn("within_trading_hours_flag", when((col("recent_volume_including_fractional_shares").isNull()) | (trim(col("recent_volume_including_fractional_shares")) == ""), "N").otherwise("Y"))
    
    from pyspark.sql.functions import when, col, trim, lit
    # Check if column exists before referencing it
    if "recent_volume_including_fractional_shares" in bronze_df_cols_renamed.columns:
        bronze_table_column_added = bronze_df_cols_renamed.withColumn(
            "within_trading_hours_flag",
            when(
                (col("recent_volume_including_fractional_shares").isNull()) |
                (trim(col("recent_volume_including_fractional_shares")) == ""),
                "N"
            ).otherwise("Y")
        )
    else:
        # Column doesn't exist yet — default to "N"
        bronze_table_column_added = bronze_df_cols_renamed.withColumn(
            "within_trading_hours_flag",
            lit("N")
        )

    ## Convert the timestamps to datetime format

    timestamp_col = "todays_updated_datetime" if "todays_updated_datetime" in bronze_table_column_added.columns else "updated_datetime"

    bronze_table_date_cols_converted = bronze_table_column_added.withColumn(
    "nearest_min_timestamp_at_the_start_of_the_aggregated_window",
    from_unixtime(col("nearest_min_timestamp_at_the_start_of_the_aggregated_window") / 1000).cast("timestamp")) \
    .withColumn(
    timestamp_col,
    from_unixtime(col(timestamp_col) / 1_000_000_000).cast("timestamp")) \
    .sort("ingestion_date", ascending=False)

    return bronze_table_date_cols_converted


"""
def add_rounded_datetime_column(df: DataFrame, input_col: str, output_col: str = "rounded_datetime") -> DataFrame:
    from pyspark.sql.functions import col, floor, from_unixtime, unix_timestamp

    return df.withColumn(
        output_col,
        from_unixtime(
            floor(unix_timestamp(col(input_col)) / (15 * 60)) * (15 * 60)
        ).cast("timestamp")
    )
"""
def add_price_1_hour_ago(df: DataFrame, timestamp_col: str, price_col: str, ticker_col: str = "ticker") -> DataFrame:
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

    from pyspark.sql.functions import col
    from pyspark.sql import functions as F

    safe_denominator = F.when(F.col(f"{col_1h_ago_price_col}") == 0, F.lit(None)).otherwise(
        F.col(f"{col_1h_ago_price_col}")
    )
    df = df.withColumn("1h_ago_return" , (( col(f"{col_1h_ago_price_col}") - col(f"{starting_price_col}") ) / col(f"{starting_price_col}") ))

    return df

def closing_price_1_hour_after(df: DataFrame, timestamp_col: str, price_col: str, ticker_col: str = "ticker") -> DataFrame:
    from pyspark.sql.functions import expr

    df_current = df.alias("current")
    df_lagged = df.alias("lagged")

    return (
        df_current.join(
            df_lagged,
            on=(
                (col(f"current.{ticker_col}") == col(f"lagged.{ticker_col}")) &
                (col(f"current.{timestamp_col}") == col(f"lagged.{timestamp_col}") - expr("INTERVAL 1 HOUR"))
            ),
            how="left"
        )
        .select(
            col(f"current.*"),  # all original columns
            col(f"lagged.{price_col}").alias("closing_price_1_hour_after")
        )
    )

def closing_price_4_hours_after(df: DataFrame, timestamp_col: str, price_col: str, ticker_col: str = "ticker") -> DataFrame:
    from pyspark.sql.functions import expr

    df_current = df.alias("current")
    df_lagged = df.alias("lagged")

    return (
        df_current.join(
            df_lagged,
            on=(
                (col(f"current.{ticker_col}") == col(f"lagged.{ticker_col}")) &
                (col(f"current.{timestamp_col}") == col(f"lagged.{timestamp_col}") - expr("INTERVAL 4 HOUR"))
            ),
            how="left"
        )
        .select(
            col(f"current.*"),  # all original columns
            col(f"lagged.{price_col}").alias("closing_price_4_hours_after")
        )
    )

def closing_price_15_mins_after(df: DataFrame, timestamp_col: str, price_col: str, ticker_col: str = "ticker") -> DataFrame:
    from pyspark.sql.functions import expr

    df_current = df.alias("current")
    df_lagged = df.alias("lagged")

    return (
        df_current.join(
            df_lagged,
            on=(
                (col(f"current.{ticker_col}") == col(f"lagged.{ticker_col}")) &
                (col(f"current.{timestamp_col}") == col(f"lagged.{timestamp_col}") - expr("INTERVAL 15 MINUTE"))
            ),
            how="left"
        )
        .select(
            col(f"current.*"),  # all original columns
            col(f"lagged.{price_col}").alias("closing_price_15_mins_after")
        )
    )

def closing_price_30_mins_after(df: DataFrame, timestamp_col: str, price_col: str, ticker_col: str = "ticker") -> DataFrame:
    from pyspark.sql.functions import expr

    df_current = df.alias("current")
    df_lagged = df.alias("lagged")

    return (
        df_current.join(
            df_lagged,
            on=(
                (col(f"current.{ticker_col}") == col(f"lagged.{ticker_col}")) &
                (col(f"current.{timestamp_col}") == col(f"lagged.{timestamp_col}") - expr("INTERVAL 30 MINUTE"))
            ),
            how="left"
        )
        .select(
            col(f"current.*"),  # all original columns
            col(f"lagged.{price_col}").alias("closing_price_30_mins_after")
        )
    )

def price_lookforward(
    df: DataFrame,
    lookforward_minutes: int,
    timestamp_col: str = "recent_min_updated_datetime_15_min_rounded",
    price_col: str = "recent_min_closing_price",
    ticker_col: str = "ticker"
) -> DataFrame:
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

    from pyspark.sql.functions import col, abs

    df = df.withColumn(f"abs_return_1h", abs(col(f"{return_1h_col}")))

    return df

def rolling_avg_1h_move(df: DataFrame) -> DataFrame:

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
    import pyspark.sql.functions as F
    safe_volatility = F.when(F.col("rolling_volatility_1h") == 0, F.lit(None)).otherwise(
        F.col("rolling_volatility_1h")
    )
    df = df.withColumn("move_z_score", F.col("closing_price_1_hour_after") / safe_volatility)
    return df



def abnormal_move_flag(df:DataFrame, z_score_threshold: float = 2.0) -> DataFrame:

    import pyspark.sql.functions as F
    df = df.withColumn("abnormal_move_flag", F.when(F.abs(F.col("move_z_score")) > z_score_threshold, 1).otherwise(0))
    df = df.withColumn("abnormal_move_desc", F.when(F.col("move_z_score").isNull(), "Not enough history")
                                            .when(F.abs(F.col("move_z_score")) >= 3, "Extreme")
                                            .when(F.abs(F.col("move_z_score")) >= 2, "Abnormal")
                                            .when(F.abs(F.col("move_z_score")) >= 1, "Elevated")
                                            .otherwise("Normal"))

    return df

def n_window_post_closing_price(df: DataFrame, n: int, closing_price_col: str, date_col: str) -> DataFrame:
    from pyspark.sql.functions import col, lead
    from pyspark.sql.window import Window

    print(f"Calculating {n}-window post closing price...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}")

    if n == 1:
        col_name = "closing_price_15_mins_after"
    elif n == 2:
        col_name = "closing_price_30_mins_after"
    elif n == 4:
        col_name = "closing_price_1_hour_after"
    elif n == 16:
        col_name = "closing_price_4_hours_after"
    else:
        col_name = f"windows_post_closing_price_{n}"

    df = df.withColumn(col_name, lead(col(f"{closing_price_col}"), n).over(window_spec))

    return df


def update_silver_delta_tbl(df, target_table, merge_col):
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
        # display(df)
        df.show()
    except Exception as e:
        raise Exception(f"Failed to write data to {target_table}: {e}") from e    
    




