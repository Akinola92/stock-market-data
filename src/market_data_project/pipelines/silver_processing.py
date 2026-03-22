import argparse
from pyspark.sql import SparkSession

from market_data_project.transforms.silver_transformations import (
    ingest_bronze_data,
    stock_market_bronze_to_silver_transformations,
    update_silver_delta_tbl,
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

    silver_df = stock_market_bronze_to_silver_transformations(bronze_table_df)

    update_silver_delta_tbl(silver_df, silver_table)
