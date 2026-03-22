def ingest_bronze_data(bronze_tbl):

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    bronze_df = spark.sql(f"SELECT * FROM {bronze_tbl}")

    return bronze_df



def stock_market_bronze_to_silver_transformations(bronze_df):

    from pyspark.sql.functions import when, col, trim , from_unixtime

    print("Performing transformations on bronze data to prepare for silver layer...")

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
    bronze_table_column_added = bronze_df_cols_renamed.withColumn("within_trading_hours_flag", when((col("recent_volume_including_fractional_shares").isNull()) | (trim(col("recent_volume_including_fractional_shares")) == ""), "N")
        .otherwise("Y"))
    
    ## Convert the timestamps to datetime format

    bronze_table_date_cols_converted = bronze_table_column_added.withColumn(
    "nearest_min_timestamp_at_the_start_of_the_aggregated_window",
    from_unixtime(col("nearest_min_timestamp_at_the_start_of_the_aggregated_window") / 1000).cast("timestamp")) \
    .withColumn(
    "updated_datetime",
    from_unixtime(col("updated_datetime") / 1_000_000_000).cast("timestamp")) \
    .sort("ingestion_date", ascending=False)

    return bronze_table_date_cols_converted








def update_silver_delta_tbl(df, target_table):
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
                "target.`nearest_min_timestamp_at_the_start_of_the_aggregated_window` = source.`nearest_min_timestamp_at_the_start_of_the_aggregated_window` "
                "AND target.`ticker` = source.`ticker`"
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
    




