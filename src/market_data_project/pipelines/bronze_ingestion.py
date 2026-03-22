import argparse
from pyspark.sql import SparkSession

from market_data_project.transforms.bronze_transformations import (
    add_ingestion_date,
    fetch_market_data,
    write_to_bronze,
)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--ticker", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    full_table_name = f"{args.catalog}.{args.schema}.{args.table}"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {args.catalog}.{args.schema}")

    df = fetch_market_data(spark=spark, ticker=args.ticker)
    df = add_ingestion_date(df)
    write_to_bronze(df, spark=spark, target_table=full_table_name)


if __name__ == "__main__":
    main()