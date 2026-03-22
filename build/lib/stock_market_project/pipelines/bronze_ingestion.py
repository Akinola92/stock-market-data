import argparse


from stock_market_project.config import load_config
from stock_market_project.transforms.bronze_transformations import fetch_market_data, add_ingestion_date, write_to_bronze




def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--ticker", required=True)
    args = parser.parse_args()

    full_table_name = f"{args.catalog}.{args.schema}.{args.table}"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {args.catalog}.{args.schema}")

    df = fetch_market_data(ticker=args.ticker)
    df = add_ingestion_date(df)
    write_to_bronze(df, full_table_name=full_table_name)


if __name__ == "__main__":
    main()


"""

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True)
    parser.add_argument("--ticker", required=True)
    parser.add_argument("--api-key", required=True)
    args = parser.parse_args()

    config = load_config(args.env)

    catalog = config["catalog"]
    schema = config["schema"]
    table = config["table"]

    full_table_name = f"{catalog}.{schema}.{table}"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

    df = fetch_market_data(ticker=args.ticker)
    df = add_ingestion_date(df)
    write_to_bronze(df, full_table_name=full_table_name, spark=spark)


if __name__ == "__main__":
    main()
"""

"""
ticker = "AAPL"

stock_market_DATA = fetch_market_data(ticker=ticker)
# fetch_market_data(ticker=ticker)

stock_market_DATA = add_ingestion_date(stock_market_DATA)   

write_to_bronze(stock_market_DATA, target_table="stock_market_data")
"""