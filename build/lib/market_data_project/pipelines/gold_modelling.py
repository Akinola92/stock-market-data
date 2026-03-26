import argparse
from pyspark.sql import SparkSession

from market_data_project.transforms.gold_transformations import ( update_gold_fact_delta_tbl)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--ticker", required=True)
    args = parser.parse_args()
    print("Starting Gold Processing Pipeline...")
    gold_catalog = f"{args.catalog}"
    update_gold_fact_delta_tbl(gold_catalog)

    print("Gold Processing Pipeline completed successfully.")

if __name__ == "__main__":
    main()
