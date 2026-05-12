from market_data_project.transforms.utils_transformations import convert_timestamp, format_tickers
"""
def get_alphavantage_news_data(api, ticker="AAPL", limit=1000, catalog="prices_project_dev"):  
  import requests
  from datetime import datetime
  from pyspark.sql.functions import max
  from pyspark.sql import SparkSession

  spark = SparkSession.builder.getOrCreate()
  df = spark.read.table(f"{catalog}.bronze.fact_news")
  max_value = df.agg(max("time_published")).collect()[0][0]   # <<< READD LATER
  # print(max_value)

  cutoff = max_value #  # REPLACE W MAX TIME IN THE GOLD TABLE

  tickers = format_tickers(ticker)

  # cutoff = datetime(2026, 4, 13, 14, 0, 0) 

  max_date = convert_timestamp(cutoff)

  url = f'https://www.alphavantage.co/query?function=NEWS_SENTIMENT&tickers={tickers}&apikey={api}&limit={limit}&time_from={max_date}'

  r = requests.get(url)
  data = r.json()

  return data
"""

def get_alphavantage_news_data(api, ticker="AAPL", limit=1000, catalog="prices_project_dev"):  
    import requests
    from datetime import datetime
    from pyspark.sql.functions import max
    from pyspark.sql import SparkSession
    import pandas as pd

    spark = SparkSession.builder.getOrCreate()
    df = spark.read.table(f"{catalog}.bronze.fact_news")
    max_value = df.agg(max("time_published")).collect()[0][0]

    cutoff = max_value
    max_date = convert_timestamp(cutoff)

    def fetch_single(ticker_str):
        """Fetch API data for a single ticker string and return as a Pandas DataFrame."""
        tickers = format_tickers(ticker_str)
        url = (
            f'https://www.alphavantage.co/query'
            f'?function=NEWS_SENTIMENT'
            f'&tickers={tickers}'
            f'&apikey={api}'
            f'&limit={limit}'
            f'&time_from={max_date}'
        )
        r = requests.get(url)
        data = r.json()

        # Extract the articles feed and normalise to a flat DataFrame
        feed = data.get("feed", [])
        return pd.DataFrame(feed)

    # --- Single ticker: fetch and return raw JSON (original behaviour) ---
    if isinstance(ticker, str):
        tickers = format_tickers(ticker)
        url = (
            f'https://www.alphavantage.co/query'
            f'?function=NEWS_SENTIMENT'
            f'&tickers={tickers}'
            f'&apikey={api}'
            f'&limit={limit}'
            f'&time_from={max_date}'
        )
        r = requests.get(url)
        return r.json()

    # --- List of tickers: loop, fetch each, combine into a single DataFrame ---
    elif isinstance(ticker, list):
        dfs = []
        for t in ticker:
            try:
                df_t = fetch_single(t)
                if not df_t.empty:
                    df_t["requested_ticker"] = t   # tag which ticker the rows came from
                    dfs.append(df_t)
            except Exception as e:
                print(f"Warning: failed to fetch data for {t}: {e}")
                continue

        if not dfs:
            raise ValueError("No data returned for any of the provided tickers.")

        combined_pdf = pd.concat(dfs, ignore_index=True)
        combined_pdf = combined_pdf.drop_duplicates()          # dedupe articles that cover multiple tickers
        return spark.createDataFrame(combined_pdf)             # return as Spark DataFrame

    else:
        raise TypeError(f"ticker must be a str or list, got {type(ticker).__name__}")

  #### Will have to update the DLT pipeline to ingest this schema instead (filtered dee)

def save_data_to_landing_zone(data, ticker="AAPL"):
    from datetime import datetime
    import os
    import json

    fmt="%Y_%m_%d_%H_%M_%S"

    current_datetime = datetime.now().strftime(fmt)

    file_name = f"alphavantage_news_date_{current_datetime}"

    # Create folder(s) if they don't exist
    #os.makedirs(f"/Volumes/prices_project/landing/news_external_vol/{ticker}", exist_ok=True)
    os.makedirs(f"/Volumes/prices_project/landing/news_external_vol", exist_ok=True)

    #with open(f"/Volumes/prices_project/landing/news_external_vol/{ticker}/{file_name}.json", "w") as f:
    with open(f"/Volumes/prices_project/landing/news_external_vol/{file_name}.json", "w") as f:
        json.dump(data, f, indent=4)



