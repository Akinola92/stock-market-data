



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



"""
TO DO:
1. Add automated Github CI/CD  steps ; Testing and Deployment -  https://www.youtube.com/watch?v=MolLJRD8kgM&t=2s || https://www.youtube.com/watch?v=SZM49lGovTg&t=314s
2. 

"""


