import argparse
from pyspark.sql import SparkSession

from market_data_project.transforms.news_landing import *

from pyspark.dbutils import DBUtils  



def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--ticker", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)  # ← instantiate dbutils explicitly


    alphavantage_api_key = dbutils.secrets.get(scope="az-kv-scope", key="alpha-api")
    
    #tickers = ["AAPL", "MSFT", "GOOGL", "AMZN", "META", "TSLA", "NVDA", "JPM", "V", "UNH"]
    tickers= ["AAPL", "MSFT"]

    df = get_alphavantage_news_data(api=alphavantage_api_key, ticker=tickers, catalog=args.catalog)
    save_data_to_landing_zone(data=df,catalog=args.catalog)


if __name__ == "__main__":
    main()