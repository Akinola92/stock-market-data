import argparse
from pyspark.sql import SparkSession

from market_data_project.transforms.silver_transformations import *
from market_data_project.transforms.presentation_transformations import *


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", required=True)
    args, _ = parser.parse_known_args()

    spark = SparkSession.builder.getOrCreate()
    # bronze_table = f"{args.catalog}.{args.schema}.{args.table}"
    silver_table = f"{args.catalog}.silver.{args.table}"
    # bronze_table_df = ingest_bronze_data(bronze_table)

    ## Long Term move the transformations below the to the silver transformations and UPDATE SILVER TABLE'S SCHEMA TO INCLUDE THESE NEW FEATURES. THEN SIMPLY LOAD THE SILVER TABLE IN THIS PRESENTATION PIPELINE

    silver_table_df = ingest_SQL_tbl(silver_table)
    silver_table_df = add_rounded_datetime_column(silver_table_df, input_col="nearest_min_timestamp_at_the_start_of_the_aggregated_window", output_col="nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded")
    silver_table_df = select_columns_from_silver_stock_market_tbl(silver_table_df)
    silver_table_df = add_price_1_hour_ago(silver_table_df, timestamp_col="nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded", price_col="nearest_min_closing_price", ticker_col="ticker")
    silver_table_df = one_hour_ago_return(silver_table_df, starting_price_col="nearest_min_closing_price", col_1h_ago_price_col="price_1_hour_ago")
    silver_table_df = abs_return_1h(silver_table_df, return_1h_col="return_1h")
    silver_table_df = rolling_avg_1h_move(silver_table_df)
    silver_table_df = rolling_volatility_1h(silver_table_df)
    silver_table_df = move_z_score(silver_table_df)
    silver_table_df = abnormal_move_flag(silver_table_df)
    silver_table_df = n_window_post_closing_price(silver_table_df, n=1, closing_price_col = "nearest_min_closing_price", date_col="nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded")
    silver_table_df = n_window_post_closing_price(silver_table_df, n=2, closing_price_col = "nearest_min_closing_price", date_col="nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded")
    silver_table_df = n_window_post_closing_price(silver_table_df, n=4, closing_price_col = "nearest_min_closing_price", date_col="nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded")
    silver_table_df = n_window_post_closing_price(silver_table_df, n=16, closing_price_col = "nearest_min_closing_price", date_col="nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded")
    # Select price columns from transformed silver table 
    silver_table_df = select_price_cols_from_transformed_silver_tbl(silver_table_df)

    ## Ingest Fact News Data

    news_data = ingest_SQL_tbl(f"{args.catalog}.bronze.fact_news")

    ## Ingest dim ticker data 

    dim_ticker = ingest_SQL_tbl(f"{args.catalog}.bronze.dim_news_ticker_id_registry")

    # Round Date col (nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded)
    news_data = add_next_15min_datetime_column(news_data, "time_published", "time_published_rounded_to_next_15_mins")
    ## Join the Fact News table and Stock Silver Table on the ticker and rounded datetime column
    news_data = news_data.alias("news")
    dim_ticker = dim_ticker.withColumnRenamed("ticker", "ticker_dim").alias("tick") # avoid duplicate column name after join

    news_data = news_data.join(dim_ticker, on=col("news.ticker_id") == col("tick.ticker_id"), how="left")
    print("News data after joining with dim ticker:")
    news_data.show()
    print(news_data.printSchema())

    silver_table_df = silver_table_df.alias("prices")

    print("Silver Table after transformations:")
    silver_table_df.show()
    print(silver_table_df.printSchema())

    news_and_prices_joined = news_data.join(silver_table_df, 
                                            (col("news.time_published_rounded_to_next_15_mins") == col("prices.nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded")) &
                                            (col("tick.ticker_dim") == col("prices.ticker")),
        how="inner"
    ).drop("ticker_id")#.drop("tick.ticker").drop("prices.ticker").drop("news.ticker_id").drop("ticker")

    print(news_and_prices_joined)

    news_and_prices_joined.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{args.catalog}.gold.pres_news_and_prices")

if __name__ == "__main__":
    main()