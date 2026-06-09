import argparse
from pyspark.sql import SparkSession

from market_data_project.transforms.silver_transformations import *
from market_data_project.transforms.presentation_transformations import *

from pyspark.sql.functions import col, coalesce, date_format 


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
    print("ingesting silver data")
    multi_stock_df = ingest_SQL_tbl(silver_table)
    multi_stock_df = multi_stock_df.select(        col("recent_min_closing_price"),
        col("recent_min_updated_datetime"),
        col("ingestion_date"),
        col("ticker"))    
    # Read in old tables to be unioned together

    print(f"silver table rows count before union: {multi_stock_df.count()}")


    print("Unioning all tables")
    stock = (spark.read.table(f"prices_project_prod.silver.stock_market_data")
            .filter(
                col("ticker").isNotNull() & 
                (col("updated_datetime") > "2026-01-01")
            )
            .select(
                col("nearest_min_closing_price").alias("recent_min_closing_price"),
                col("updated_datetime").alias("recent_min_updated_datetime"), 
                col("ingestion_date"),
                col("ticker"))
            )

    orig_stock = (spark.read.table(f"prices_project.silver.stock_market_data")
                .filter(
                    col("ticker").isNotNull() & 
                    (col("updated_datetime") > "2026-01-01")
                )
                .select(
                    col("nearest_min_closing_price").alias("recent_min_closing_price"),
                    col("updated_datetime").alias("recent_min_updated_datetime"),
                    col("ingestion_date"),
                    col("ticker")
                ))
    
    silver_table_df = (multi_stock_df
                        .unionAll(stock)
                        .unionAll(orig_stock)
                        .orderBy(col("recent_min_updated_datetime").asc())
                        .withColumn("updated_datetime",col("recent_min_updated_datetime"))
                        )

    print(f"silver table rows count after union: {silver_table_df.count()}")

    print("rounding date column to colsed 15mins")
    silver_table_df = add_rounded_datetime_column(silver_table_df, input_col="recent_min_updated_datetime", output_col="recent_min_updated_datetime_15_min_rounded")
    #silver_table_df = select_columns_from_silver_stock_market_tbl(silver_table_df)
    print("caclulating price 1 hour ago")
    silver_table_df = add_price_1_hour_ago(silver_table_df, timestamp_col="recent_min_updated_datetime", price_col="recent_min_closing_price", ticker_col="ticker")
    print("calcylating retun from price 1h ago")
    silver_table_df = one_hour_ago_return(silver_table_df, starting_price_col="recent_min_closing_price", col_1h_ago_price_col="price_1_hour_ago")
    #silver_table_df = n_window_post_closing_price(silver_table_df, n=1, closing_price_col = "recent_min_closing_price", date_col="recent_min_updated_datetime_15_min_rounded")
    #silver_table_df = n_window_post_closing_price(silver_table_df, n=2, closing_price_col = "recent_min_closing_price", date_col="recent_min_updated_datetime_15_min_rounded")
    #silver_table_df = n_window_post_closing_price(silver_table_df, n=4, closing_price_col = "recent_min_closing_price", date_col="recent_min_updated_datetime_15_min_rounded")
    #silver_table_df = n_window_post_closing_price(silver_table_df, n=16, closing_price_col = "recent_min_closing_price", date_col="recent_min_updated_datetime_15_min_rounded")
    print("calculating the price & return x moments after")
    print(f"silver table rows count: {silver_table_df.count()}")
    #silver_table_df = closing_price_1_hour_after(silver_table_df, timestamp_col="recent_min_updated_datetime", price_col="recent_min_closing_price", ticker_col="ticker")
    #silver_table_df = closing_price_4_hours_after(silver_table_df, timestamp_col="recent_min_updated_datetime", price_col="recent_min_closing_price", ticker_col="ticker")
    #silver_table_df = closing_price_15_mins_after(silver_table_df, timestamp_col="recent_min_updated_datetime", price_col="recent_min_closing_price", ticker_col="ticker")
    #silver_table_df = closing_price_30_mins_after(silver_table_df, timestamp_col="recent_min_updated_datetime", price_col="recent_min_closing_price", ticker_col="ticker")
    silver_table_df = price_lookforward(silver_table_df, lookforward_minutes=15)
    silver_table_df = price_lookforward(silver_table_df, lookforward_minutes=30)
    silver_table_df = price_lookforward(silver_table_df, lookforward_minutes=60)
    silver_table_df = price_lookforward(silver_table_df, lookforward_minutes=240)
    #print("calculating the return of the price x moments after")
    # silver_table_df = return_cols(silver_table_df)
    print("calculating the abs 1h return")
    print(f"silver table rows count: {silver_table_df.count()}")

    silver_table_df = abs_return_1h(silver_table_df, return_1h_col="return_60m_after")
    print("calculating the rolling avg 1h after")

    silver_table_df = rolling_avg_1h_move(silver_table_df)
    print("calculating the rolling volatility")
    silver_table_df = rolling_volatility_1h(silver_table_df)
    print("calculating the moce z score")
    silver_table_df = move_z_score(silver_table_df)
    print("flagging abnormal price movements")
    silver_table_df = abnormal_move_flag(silver_table_df)
    # Select price columns from transformed silver table 
    print("selecting columns from the silver table")
    silver_table_df = select_price_cols_from_transformed_silver_tbl(silver_table_df).alias("prices")
    print(f"silver table rows count: {silver_table_df.count()}")

    ## Ingest Fact News Data

    print("ingesting the news data")
    news_data = ingest_SQL_tbl(f"{args.catalog}.bronze.fact_news")

    ## Ingest dim ticker data 
    print("loading the ticker data")
    dim_ticker = ingest_SQL_tbl(f"{args.catalog}.bronze.dim_news_ticker_id_registry")

    # Round Date col (nearest_min_timestamp_at_the_start_of_the_aggregated_window_15_min_rounded)
    print("Rounding the date column in the news table to the 15min window")
    news_data = add_next_15min_datetime_column(news_data, "time_published", "time_published_rounded_to_next_15_mins").alias("news")

    dim_ticker = dim_ticker.withColumnRenamed("ticker", "ticker_dim").alias("tick") # avoid duplicate column name after join

    print("adding ticker data to news df")
    news_data = news_data.join(dim_ticker, on=col("news.ticker_id") == col("tick.ticker_id"), how="left")

    print("Joining news data to prices data")
    news_and_prices_joined = news_data.join(silver_table_df, 
                                            (col("news.time_published_rounded_to_next_15_mins") == col("prices.recent_min_updated_datetime_15_min_rounded")) &
                                            (col("tick.ticker_dim") == col("prices.ticker")),
        how="outer"
    ).drop("ticker_id")#.drop("tick.ticker").drop("prices.ticker").drop("news.ticker_id").drop("ticker")

    print("adding the datetime key column")
    news_and_prices_joined = news_and_prices_joined.withColumn(
        "datetime_key",
        date_format(coalesce(col("recent_min_updated_datetime"), col("time_published")), "yyyyMMddHHmm").cast("long")  # long not int — 12 digits exceeds int range
    )

    print(f"news rows count before transformations: {news_data.count()}")
    print(f"prices rows count before transformations: {silver_table_df.count()}")
    print(f"news_and_prices rows count before transformations: {news_and_prices_joined.count()}")

    ####### Apply additional transformations here
    print("applying advanced transformations")
    df = sentiment_bucket(news_and_prices_joined)
    df = abnormal_move_flag(df)
    df = sentiment_move_aligned(df)
    ticker_df = ticker_fact_table(df)
    ticker_df = add_span_days_per_ticker(ticker_df)
    ticker_df = add_article_count_per_ticker(df, ticker_df)
    ticker_df = surv_score(ticker_df)
    ticker_df = add_risk_tier(ticker_df)
    df = calc_gap_hours_since_last(df)
    ticker_df = gaps_per_ticker(df, ticker_df)
    ticker_df = calc_post_gap_metrics(df, ticker_df).where(col("ticker").isNotNull())
    ticker_df = calc_beta_rsquared_pvalue_risk(df, ticker_df)
    news_and_prices_joined = vol_per_ticker_and_15_min(df)

    print("additional logs")
    count = news_and_prices_joined.count()
    print(f"Row count: {count}")




    ##### Write to 2 new tables here 
    print("saving data to table pres_news_...")
    news_and_prices_joined.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{args.catalog}.gold.pres_news_and_multi_ticker_prices")

    print("saving data to fact_ticker table")
    ticker_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{args.catalog}.gold.fact_ticker")

if __name__ == "__main__":
    main()