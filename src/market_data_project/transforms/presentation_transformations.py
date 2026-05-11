from pyspark.sql import DataFrame


def select_columns_from_silver_stock_market_tbl(df):

    df = df.select("ticker", \
                   "ingestion_date", \
                   "updated_datetime", \
                   "nearest_min_timestamp_at_the_start_of_the_aggregated_window" , \
                   "nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded", \
                    "nearest_min_opening_price", "nearest_min_closing_price", "nearest_min_highest_price" , \
                    "nearest_min_lowest_price", "nearest_min_number_of_transactions", \
                    "nearest_min_volume_including_fractional_shares" , "nearest_min_vol_traded_in_time_period" , \
                    "nearest_min_vol_weighted_average_price")

    return df

def select_price_cols_from_transformed_silver_tbl(df: DataFrame) -> DataFrame:

    return df.select("ticker", \
                     "recent_min_closing_price", \
                     "recent_min_updated_datetime_15_min_rounded" , \
                        "closing_price_15_mins_after" , \
                        "closing_price_30_mins_after" , \
                        "closing_price_1_hour_after" , \
                        "closing_price_4_hours_after", \
                        "return_1h", \
                        "abs_return_1h", \
                        "rolling_avg_1h_move", \
                        "rolling_volatility_1h", \
                        "move_z_score", \
                        "abnormal_move_flag", "abnormal_move_desc")



from pyspark.sql.functions import col, expr,  ceil, from_unixtime, unix_timestamp



def add_next_15min_datetime_column(df: DataFrame, input_col: str, output_col: str = "next_rounded_datetime") -> DataFrame:
    return df.withColumn(
        output_col,
        from_unixtime(
            ceil(unix_timestamp(col(input_col)) / (15 * 60)) * (15 * 60)
        ).cast("timestamp")
    )


def add_price_1_hour_after(df: DataFrame, timestamp_col: str, price_col: str, ticker_col: str = "ticker") -> DataFrame:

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
            col(f"lagged.{price_col}").alias("price_1_hour_after")
        )
    )



#######################


def load_table(df):
    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession

    print("Loading the silver data...")
    
    spark = SparkSession.builder.getOrCreate()

    tbl = spark.sql(f"select * from {df}")

    return tbl

def convert_datetime_col_to_date(df, datetime_col):
    from pyspark.sql.functions import col
    print(f"Converting {datetime_col} from datetime to date format...")

    df = df.withColumn(f"date_format_{datetime_col}", col(f"{datetime_col}").cast("date"))
    return df