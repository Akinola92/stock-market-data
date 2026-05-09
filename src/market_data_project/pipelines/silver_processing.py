import argparse
from pyspark.sql import SparkSession

from market_data_project.transforms.silver_transformations import (
    ingest_bronze_data,
    stock_market_bronze_to_silver_transformations,
    update_silver_delta_tbl,
    rename_columns,
    select_needed_columns,
    convert_time_col_to_datetime_format,
    add_rounded_datetime_column,

)




def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", required=True)
    args, _ = parser.parse_known_args()

    spark = SparkSession.builder.getOrCreate()
    bronze_table = f"{args.catalog}.{args.schema}.{args.table}"
    silver_table = f"{args.catalog}.silver.{args.table}"
    bronze_table_df = ingest_bronze_data(bronze_table)
    df = rename_columns(bronze_table_df)  # rename cols
    df = select_needed_columns(df)  # select cols
    df = convert_time_col_to_datetime_format(df, "recent_min_updated_datetime")  # convert time cols
    df = convert_time_col_to_datetime_format(df, "todays_updated_datetime")
    df = add_rounded_datetime_column(df, "recent_min_updated_datetime" , "recent_min_updated_datetime_15_min_rounded")  # round time cols to last 15 mins
    df = add_rounded_datetime_column(df, "todays_updated_datetime" , "todays_updated_datetime_15_min_rounded")  # round time cols to last 15 mins

    # silver_df = stock_market_bronze_to_silver_transformations(bronze_table_df)

    update_silver_delta_tbl(df, silver_table,"recent_min_updated_datetime")
