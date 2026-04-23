from market_data_project.transforms.utils_transformations import convert_timestamp

def get_alphavantage_news_data(api, ticker="AAPL", limit=1000, catalog="prices_project_dev"):  
  import requests
  from datetime import datetime
  from pyspark.sql.functions import max
  from pyspark.sql import SparkSession

  spark = SparkSession.builder.getOrCreate()
  df = spark.read.table(f"{catalog}.bronze.fact_news")
  # max_value = df.agg(max("time_published")).collect()[0][0]   # <<< READD LATER
  # print(max_value)

  # cutoff = max_value #  # REPLACE W MAX TIME IN THE GOLD TABLE

  cutoff = datetime(2026, 4, 13, 14, 0, 0) 

  max_date = convert_timestamp(cutoff)

  url = f'https://www.alphavantage.co/query?function=NEWS_SENTIMENT&tickers={ticker}&apikey={api}&limit={limit}&time_from={max_date}'

  r = requests.get(url)
  data = r.json()

  return data

  #### Will have to update the DLT pipeline to ingest this schema instead (filtered dee)

def save_data_to_landing_zone(data, ticker="AAPL"):
    from datetime import datetime
    import os
    import json

    fmt="%Y_%m_%d_%H_%M_%S"

    current_datetime = datetime.now().strftime(fmt)

    file_name = f"alphavantage_news_date_{current_datetime}"

    # Create folder(s) if they don't exist
    os.makedirs(f"/Volumes/prices_project/landing/news_external_vol/{ticker}", exist_ok=True)

    with open(f"/Volumes/prices_project/landing/news_external_vol/{ticker}/{file_name}.json", "w") as f:
        json.dump(data, f, indent=4)