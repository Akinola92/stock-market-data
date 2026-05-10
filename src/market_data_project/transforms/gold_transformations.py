


def load_table(df):
    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession

    print("Loading the silver data...")
    
    spark = SparkSession.builder.getOrCreate()

    tbl = spark.sql(f"select * from {df}")

    return tbl

def convert_datetime_col_to_date(df, dateime_col):
    from pyspark.sql.functions import col
    print(f"Converting {dateime_col} from datetime to date format...")

    df = df.withColumn(f"date_format_{dateime_col}", col(f"{dateime_col}").cast("date"))
    return df

def create_daily_rank_col(df):

    from pyspark.sql.functions import row_number, to_date, col
    from pyspark.sql.window import Window

    print("Creating daily rank column to identify the most recent record for each ticker and ingestion date...")

    window_spec = Window.partitionBy("ticker", col("date_format_ingestion_date")).orderBy(col("ingestion_date").desc())

    df = df.withColumn("daily_rank", row_number().over(window_spec))

    return df

def n_day_prior_closing_price(df, n , closing_price_col, date_col):

    from pyspark.sql.functions import lag, col
    from pyspark.sql.window import Window

    print(f"Calculating {n}-day prior closing price...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}")

    df = df.withColumn(f"days_prior_closing_price_{n}", lag(col(f"{closing_price_col}"), n, 0).over(window_spec))

    return df

def n_day_window_average_volume_traded(df, n , volume_column, date_col):

    from pyspark.sql.functions import lag, col , avg , round
    from pyspark.sql.window import Window

    print(f"Calculating {n}-day window average volume traded...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}").rowsBetween(-(n - 1), Window.currentRow)

    df = df.withColumn(f"{n}_days_average_volume_traded", round(avg(col(f"{volume_column}")).over(window_spec), 2))

    return df


def n_day_window_average_closing_price(df, n , closing_price_column, date_col):

    from pyspark.sql.functions import lag, col , avg , round
    from pyspark.sql.window import Window

    print(f"Calculating {n}-day window average closing price...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}").rowsBetween(-(n - 1), Window.currentRow)

    df = df.withColumn(f"{n}_days_average_closing_price", round(avg(col(f"{closing_price_column}")).over(window_spec), 2))

    return df

def filter_silver_df_for_daily_rank_eq_1(df):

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

    from pyspark.sql.functions import lag, col , avg , round , stddev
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


def average_volume_traded(df,  volume_column, date_col):

    from pyspark.sql.functions import col , avg , round
    from pyspark.sql.window import Window

    print(f"Calculating {volume_column} average over entire history...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}").rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

    df = df.withColumn(f"average_volume_traded", round(avg(col(f"{volume_column}")).over(window_spec), 2))

    return df

def overall_average_closing_price(df,  closing_price_column, date_col):

    from pyspark.sql.functions import col , avg , round
    from pyspark.sql.window import Window

    print(f"Calculating {closing_price_column} average over entire history...")

    window_spec = Window.partitionBy("ticker").orderBy(f"{date_col}").rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

    df = df.withColumn(f"overall_average_closing_price", round(avg(col(f"{closing_price_column}")).over(window_spec), 2))

    return df

def relative_volume(df, vol_column):
    from pyspark.sql.functions import col , round

    print("Calculating relative volume...")

    df = df.withColumn(f"relative_volume", col(f"{vol_column}") / col("average_volume_traded") )

    return df

def overnight_price_gap(df, todays_opening_price_column, previous_day_closing_price_column):
    from pyspark.sql.functions import col , round

    print("Calculating overnight price gap percentage...")

    df = df.withColumn(f"overnight_price_gap_pct", ((   col(f"{todays_opening_price_column}") - col(f"{previous_day_closing_price_column}") )/ col(f"{previous_day_closing_price_column}") ) * 100 )

    return df


def daily_Amihud_Illiquidity_Ratio(df, opening_price_col, closing_price_col, volume_column):
    from pyspark.sql.functions import col , round

    print("Calculating daily Amihud Illiquidity Ratio...")

    df = df.withColumn("daily_Amihud_Illiquidity_Ratio", ( (   col(f"{closing_price_col}") - col(f"{opening_price_col}") )/ col(f"{opening_price_col}") ) / col(f"{volume_column}") )

    return df

def daily_Amihud_Illiquidity_Ratio_rank(df):

    from pyspark.sql.functions import col , row_number
    from pyspark.sql.window import Window

    print("Calculating daily Amihud Illiquidity Ratio rank...")

    window_spec = Window.partitionBy("ticker").orderBy(col("daily_Amihud_Illiquidity_Ratio").desc())

    df = df.withColumn("illiquidity_rank", row_number().over(window_spec))

    return df

def daily_return_pct(df, todays_closing_price_col, previous_day_closing_price_col):
    from pyspark.sql.functions import col , round
    from pyspark.sql.window import Window

    print("Calculating daily return percentage...")

    df = df.withColumn("daily_return_pct", ((   col(f"{todays_closing_price_col}") - col(f"{previous_day_closing_price_col}") )/ col(f"{previous_day_closing_price_col}") ) * 100 )
    
    return df


def select_columns_for_gold_fact_table(df):

    df = df.select("ingestion_date", \
                   "date_format_ingestion_date", \
                   "ticker", \
                   "recent_closing_price", \
                   "recent_opening_price", \
                   "recent_highest_price", \
                   "recent_lowest_price", \
                   "recent_volume_traded", \
                   "recent_volume_including_fractional_shares", \
                   "recent_volume_weighted_average_price", \
                   "previous_day_closing_price", \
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


def select_columns_for_multi_ticker_gold_fact_table(df):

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

def load_data_into_gold_daily_fact_table(df, catalog):

    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder.getOrCreate()


    # Create Gold schema if it doesn't exist
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")

    silver_table = f"{catalog}.silver.stock_market_data"

    gold_fact_table = f"{catalog}.gold.fact_daily_stock_market"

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


def load_data_into_multi_ticker_gold_daily_fact_table(df, catalog):

    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder.getOrCreate()

    # Create Gold schema if it doesn't exist
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")


    gold_fact_table = f"{catalog}.gold.fact_daily_stock_market_multi_ticker"

    print("transformed silver table:")
    # print(df)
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




def update_gold_fact_delta_tbl(catalog):

    import pyspark.sql.functions as F
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder.getOrCreate()


    # Create Gold schema if it doesn't exist
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")

    silver_table = f"{catalog}.silver.stock_market_data"

    gold_fact_table = f"{catalog}.gold.fact_daily_stock_market"

    # Applies transformations to Silver/Source data to create Gold Fact table with features for modelling.
    df = spark.sql(f"WITH daily_ranked_tbl AS ( \
    SELECT * FROM ( \
        SELECT row_number() OVER ( PARTITION BY ticker, to_date(ingestion_date, `yyyy-MM-dd`) ORDER BY ingestion_date DESC ) AS daily_rank, \
        to_date(ingestion_date, `yyyy-MM-dd`) AS ingestion_date_col, ingestion_date, ticker, \
        recent_volume_weighted_average_price, recent_volume_traded, recent_opening_price, recent_closing_price, recent_highest_price, recent_lowest_price \
        FROM {silver_table} \
        WHERE recent_volume_including_fractional_shares IS NOT NULL \
    ) WHERE daily_rank = 1 )  \
    , lagged_tbl AS ( \
    SELECT *,  \
    LAG(recent_closing_price, 1, 0) OVER ( PARTITION BY ticker ORDER BY ingestion_date_col ) AS prev_closing_price , \
    LAG(recent_closing_price, 2, 0) OVER ( PARTITION BY ticker ORDER BY ingestion_date_col ) AS 2_days_prior_closing_price ,  \
    LAG(recent_closing_price, 3, 0) OVER ( PARTITION BY ticker ORDER BY ingestion_date_col ) AS 3_days_prior_closing_price , \
    LAG(recent_closing_price, 4, 0) OVER ( PARTITION BY ticker ORDER BY ingestion_date_col ) AS 4_days_prior_closing_price  \
    FROM daily_ranked_tbl ) \
    SELECT  \
    ( (recent_closing_price - recent_opening_price) / recent_opening_price ) / recent_volume_traded AS daily_Amihud_Illiquidity_Ratio, \
    row_number() OVER ( PARTITION BY ticker ORDER BY ( (recent_closing_price - recent_opening_price) / recent_opening_price ) / recent_volume_traded DESC   ) AS illiquidity_rank, \
    try_divide((recent_closing_price - prev_closing_price) , prev_closing_price ) * 100 as daily_return_pct, \
    round(AVG(recent_closing_price) over (PARTITION BY ticker order by ingestion_date_col ) , 2) as overall_average_closing_price , \
    round(AVG(recent_closing_price) over (PARTITION BY ticker order by ingestion_date_col  ROWS BETWEEN 1 PRECEDING AND CURRENT ROW ) , 2) as 2_day_window_average_closing_price, \
    round(AVG(recent_closing_price) over (PARTITION BY ticker order by ingestion_date_col  ROWS BETWEEN 2 PRECEDING AND CURRENT ROW ) , 2) as 3_day_window_average_closing_price, \
    round(AVG(recent_closing_price) over (PARTITION BY ticker order by ingestion_date_col  ROWS BETWEEN 3 PRECEDING AND CURRENT ROW ) , 2) as 4_day_window_average_closing_price, \
    round(AVG(recent_closing_price) over (PARTITION BY ticker order by ingestion_date_col  ROWS BETWEEN 4 PRECEDING AND CURRENT ROW ) , 2) as 5_day_window_average_closing_price, \
    round(AVG(recent_volume_traded) over (PARTITION BY ticker order by ingestion_date_col ) , 2) as overall_daily_average_volume_traded ,  \
    round(AVG(recent_volume_traded) over (PARTITION BY ticker order by ingestion_date_col  ROWS BETWEEN 1 PRECEDING AND CURRENT ROW ) , 2) as 2_day_window_average_vol_traded, \
    round(AVG(recent_volume_traded) over (PARTITION BY ticker order by ingestion_date_col  ROWS BETWEEN 2 PRECEDING AND CURRENT ROW ) , 2) as 3_day_window_average_vol_traded, \
    round(AVG(recent_volume_traded) over (PARTITION BY ticker order by ingestion_date_col  ROWS BETWEEN 3 PRECEDING AND CURRENT ROW ) , 2) as 4_day_window_average_vol_traded, \
    round(AVG(recent_volume_traded) over (PARTITION BY ticker order by ingestion_date_col  ROWS BETWEEN 4 PRECEDING AND CURRENT ROW ) , 2) as 5_day_window_average_vol_traded, \
    recent_volume_traded, \
    STDDEV(try_divide((recent_closing_price - prev_closing_price) , prev_closing_price )) OVER (PARTITION BY ticker ORDER BY ingestion_date_col ROWS BETWEEN 2 PRECEDING AND CURRENT ROW ) AS 3_day_rolling_volatility, \
    STDDEV(try_divide((recent_closing_price - prev_closing_price) , prev_closing_price )) OVER (PARTITION BY ticker ORDER BY ingestion_date_col ROWS BETWEEN 3 PRECEDING AND CURRENT ROW ) AS 4_day_rolling_volatility, \
    STDDEV(try_divide((recent_closing_price - prev_closing_price) , prev_closing_price )) OVER (PARTITION BY ticker ORDER BY ingestion_date_col ROWS BETWEEN 4 PRECEDING AND CURRENT ROW ) AS 5_day_rolling_volatility, \
    recent_volume_traded / round(AVG(recent_volume_traded) over (order by ingestion_date_col ) , 2)   as relative_volume, \
    try_divide((recent_opening_price - prev_closing_price ) , prev_closing_price )* 100 as price_gap_pct ,  \
    * except(daily_rank) \
    FROM lagged_tbl \
    ORDER BY ingestion_date_col DESC")

    # Writes the transformed Gold Fact data back to a new Delta table in the Gold layer, merging with existing data if the table already exists.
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
                "target.`ingestion_date_col` = source.`ingestion_date_col` "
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


