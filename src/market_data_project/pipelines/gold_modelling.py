import argparse
from pyspark.sql import SparkSession

from market_data_project.transforms.gold_transformations import *


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--ticker", required=True)
    args = parser.parse_args()
    print("Starting Gold Processing Pipeline...")
    # gold_catalog = f"{args.catalog}"

    print(f"Loading data from silver table: {args.catalog}.silver.{args.table}")
    df = load_table(f"{args.catalog}.silver.{args.table}")
    df.show()
    df = convert_datetime_col_to_date(df, "ingestion_date")
    df = create_daily_rank_col(df)
    df = filter_silver_df_for_daily_rank_eq_1(df)
    df = n_day_prior_closing_price(df, n=1 , closing_price_col="todays_closing_price", date_col="ingestion_date")
    df = n_day_prior_closing_price(df, n=2 , closing_price_col="todays_closing_price", date_col="ingestion_date")
    df = n_day_prior_closing_price(df, n=3 , closing_price_col="todays_closing_price", date_col="ingestion_date")
    df = n_day_prior_closing_price(df, n=4 , closing_price_col="todays_closing_price", date_col="ingestion_date")
    df = n_day_prior_closing_price(df, n=5 , closing_price_col="todays_closing_price", date_col="ingestion_date")
    df = n_day_window_average_volume_traded(df, n=1, volume_column="todays_volume_traded", date_col="ingestion_date")
    df = n_day_window_average_volume_traded(df, n=2, volume_column="todays_volume_traded", date_col="ingestion_date")
    df = n_day_window_average_volume_traded(df, n=3, volume_column="todays_volume_traded", date_col="ingestion_date")
    df = n_day_window_average_volume_traded(df, n=4, volume_column="todays_volume_traded", date_col="ingestion_date")
    df = n_day_window_average_volume_traded(df, n=5, volume_column="todays_volume_traded", date_col="ingestion_date")
    df = n_day_window_average_closing_price(df, n=1, closing_price_column="todays_closing_price", date_col="ingestion_date")
    df = n_day_window_average_closing_price(df, n=2, closing_price_column="todays_closing_price", date_col="ingestion_date")
    df = n_day_window_average_closing_price(df, n=3, closing_price_column="todays_closing_price", date_col="ingestion_date")
    df = n_day_window_average_closing_price(df, n=4, closing_price_column="todays_closing_price", date_col="ingestion_date")
    df = n_day_window_average_closing_price(df, n=5, closing_price_column="todays_closing_price", date_col="ingestion_date")
    df = n_day_rolling_volatility(df, n=1, date_col="ingestion_date", closing_price_col="todays_closing_price", previous_day_closing_price_col="yesterdays_closing_price")
    df = n_day_rolling_volatility(df, n=2, date_col="ingestion_date", closing_price_col="todays_closing_price", previous_day_closing_price_col="yesterdays_closing_price")
    df = n_day_rolling_volatility(df, n=3, date_col="ingestion_date", closing_price_col="todays_closing_price", previous_day_closing_price_col="yesterdays_closing_price")
    df = n_day_rolling_volatility(df, n=4, date_col="ingestion_date", closing_price_col="todays_closing_price", previous_day_closing_price_col="yesterdays_closing_price")
    df = n_day_rolling_volatility(df, n=5, date_col="ingestion_date", closing_price_col="todays_closing_price", previous_day_closing_price_col="yesterdays_closing_price")
    df = average_volume_traded(df, volume_column="todays_volume_traded", date_col="ingestion_date")
    df = overall_average_closing_price(df, closing_price_column="todays_closing_price", date_col="ingestion_date")
    df = relative_volume(df, "todays_volume_traded")
    df = overnight_price_gap(df, "todays_opening_price", "yesterdays_closing_price")
    df = daily_Amihud_Illiquidity_Ratio(df, "todays_opening_price", "todays_closing_price", "todays_volume_traded")
    df = daily_Amihud_Illiquidity_Ratio_rank(df)
    df = daily_return_pct(df, "todays_closing_price", "yesterdays_closing_price")
    df = select_columns_for_multi_ticker_gold_fact_table(df)
    print("*****")
    print("Transformed Silver Tbl")
    df.show()
    print("*****")
    load_data_into_multi_ticker_gold_daily_fact_table(df, catalog=args.catalog) 



    print("Gold Processing Pipeline completed successfully.")

if __name__ == "__main__":
    main()
