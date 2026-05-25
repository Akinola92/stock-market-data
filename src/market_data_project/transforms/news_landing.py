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

DEFAULT_TIME_FROM = "20260401T0000"  # Default cutoff if ticker has no history in fact_news

def get_alphavantage_news_data(api, ticker="AAPL", limit=1000, catalog="prices_project_dev"):  
    import requests
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    import pandas as pd
    import time


    spark = SparkSession.builder.getOrCreate()

    # Join fact_news to the ticker registry to resolve ticker symbols
    fact_news = spark.read.table(f"{catalog}.bronze.fact_news")
    dim_ticker = spark.read.table(f"{catalog}.bronze.dim_news_ticker_id_registry")

    fact_news_with_ticker = (
        fact_news
        .join(dim_ticker, on="ticker_id", how="left")
    )

    def fetch_single(ticker_str, time_from=DEFAULT_TIME_FROM):
        """
        Fetch API data for a single ticker. Defaults to DEFAULT_TIME_FROM
        if no cutoff is available for this ticker.
        """
        formatted = format_tickers(ticker_str)
        print(f"  Raw ticker: '{ticker_str}' → formatted: '{formatted}'")  # ADD THIS
        url = (
            f'https://www.alphavantage.co/query'
            f'?function=NEWS_SENTIMENT'
            f'&tickers={formatted}'
            f'&apikey={api}'
            f'&limit={limit}'
            f'&time_from={time_from}'
        )
        print(f"  URL: {url}")
        r = requests.get(url)
        print(f"  Response: {r}" )
        data = r.json()
        #print(f"  Raw response for {ticker_str}: {data}")
        feed = data.get("feed", [])
        #print(f"  Parsed feed for {ticker_str}: {feed}")
        return pd.DataFrame(feed)

    # --- Single ticker: fetch and return raw JSON (original behaviour) ---
    if isinstance(ticker, str):
        global_max = (
            fact_news_with_ticker
            .filter(F.col("ticker") == ticker)
            .agg(F.max("time_published"))
            .collect()[0][0]
        )
        max_date = convert_timestamp(global_max) if global_max else DEFAULT_TIME_FROM

        formatted = format_tickers(ticker)
        url = (
            f'https://www.alphavantage.co/query'
            f'?function=NEWS_SENTIMENT'
            f'&tickers={formatted}'
            f'&apikey={api}'
            f'&limit={limit}'
            f'&time_from={max_date}'
        )
        r = requests.get(url)
        return r.json()

    # --- List of tickers: per-ticker cutoff, loop, fetch, combine ---
    elif isinstance(ticker, list):

        # Build cutoff map via the joined view — single Spark scan
        ticker_cutoff_df = (
            fact_news_with_ticker
            .filter(F.col("ticker").isin(ticker))
            .groupBy("ticker")
            .agg(F.max("time_published").alias("max_time"))
        )
        cutoff_map = {
            row["ticker"]: convert_timestamp(row["max_time"])
            for row in ticker_cutoff_df.collect()
        }

        print(f"API key present: {bool(api)}")
        print(f"Cutoff map: {cutoff_map}")

        # Test one raw request and print the full response
        test = requests.get(
            f"https://www.alphavantage.co/query?function=NEWS_SENTIMENT"
            f"&tickers=MSFT&apikey={api}&limit=5"
            f"&time_from={cutoff_map.get('MSFT', DEFAULT_TIME_FROM)}"
        ).json()
        print(f"Test response: {test}")
        print(f"Test response keys: {list(test.keys())}")
        print(f"Feed length: {len(test.get('feed', []))}")

        dfs = []
        for t in ticker:
            try:
                time_from = cutoff_map.get(t, DEFAULT_TIME_FROM)
                print(f"Fetching {t} | time_from: {time_from}")
                
                time.sleep(2.2)  # slightly over 1s to be safe against clock skew
                
                df_t = fetch_single(t, time_from=time_from)

                if not df_t.empty:
                    df_t["requested_ticker"] = t
                    dfs.append(df_t)
                else:
                    print(f"  No new articles returned for {t}")

            except RuntimeError as e:
                # Rate limit is fatal — no point continuing the loop
                print(f"Warning: failed to fetch data for {t}: {e}")
                raise
            except Exception as e:
                print(f"Warning: failed to fetch data for {t}: {e}")
                continue

        if not dfs:
            raise ValueError("No data returned for any of the provided tickers.")

        combined_pdf = pd.concat(dfs, ignore_index=True)

        for col in combined_pdf.columns:
            if combined_pdf[col].apply(lambda x: isinstance(x, list)).any():
                combined_pdf[col] = combined_pdf[col].apply(str)

        combined_pdf = combined_pdf.drop_duplicates()
        return spark.createDataFrame(combined_pdf)

    else:
        raise TypeError(f"ticker must be a str or list, got {type(ticker).__name__}")

  #### Will have to update the DLT pipeline to ingest this schema instead (filtered dee)
"""
def save_data_to_landing_zone(data, ticker="AAPL"):
    from datetime import datetime
    import os
    import json
    from pyspark.dbutils import DBUtils 
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate() 
    dbutils = DBUtils(spark)  # ← instantiate dbutils explicitly

    fmt="%Y_%m_%d_%H_%M_%S"

    current_datetime = datetime.now().strftime(fmt)

    file_name = f"alphavantage_news_date_{current_datetime}"
    volume_path = "/Volumes/prices_project/landing/NEW_news_external_vol"
    file_path = f"{volume_path}/{file_name}.json"

    # ✅ Convert Spark DataFrame → Python list of dicts, then serialise
    data_as_json = json.dumps(data.toJSON().collect())

    dbutils.fs.put(file_path, data_as_json, overwrite=True)

    # Create folder(s) if they don't exist
    #os.makedirs(f"/Volumes/prices_project/landing/news_external_vol/{ticker}", exist_ok=True)
    #os.makedirs(f"/Volumes/prices_project/landing/NEW_news_external_vol", exist_ok=True)

    #with open(f"/Volumes/prices_project/landing/news_external_vol/{ticker}/{file_name}.json", "w") as f:
    #with open(f"/Volumes/prices_project/landing/NEW_news_external_vol/{file_name}.json", "w") as f:
    #    json.dump(data, f, indent=4)
"""

"""
def save_data_to_landing_zone(data, ticker="AAPL"):
    from datetime import datetime
    import json
    from pyspark.dbutils import DBUtils
    from pyspark.sql import SparkSession, DataFrame

    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)

    fmt = "%Y_%m_%d_%H_%M_%S"
    current_datetime = datetime.now().strftime(fmt)

    file_name = f"alphavantage_news_date_{current_datetime}"
    volume_path = "/Volumes/prices_project/landing/NEW_news_external_vol"
    file_path = f"{volume_path}/{file_name}.json"

    # Handle Spark DataFrame
    if isinstance(data, DataFrame):
        data_as_json = json.dumps(
            [json.loads(row) for row in data.toJSON().collect()]
        )

    # Handle raw JSON dict (single ticker API response)
    elif isinstance(data, dict):
        data_as_json = json.dumps(data.get("feed", []))

    # Handle already-parsed list of records
    elif isinstance(data, list):
        data_as_json = json.dumps(data)

    else:
        raise TypeError(f"Unsupported data type: {type(data).__name__}. Expected DataFrame, dict, or list.")

    dbutils.fs.put(file_path, data_as_json, overwrite=True)
    print(f"Saved to: {file_path}")
"""


def save_data_to_landing_zone(data, ticker="AAPL", catalog="prices_project_dev"):
    from datetime import datetime
    import json
    from pyspark.dbutils import DBUtils
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)

    fmt = "%Y_%m_%d_%H_%M_%S"
    current_datetime = datetime.now().strftime(fmt)
    file_name = f"alphavantage_news_date_{current_datetime}"
    schema_name = "landing"
    volume_path = f"/Volumes/{catalog}/{schema_name}/NEW_news_external_vol"
    file_path = f"{volume_path}/{file_name}.json"

    # --- Create catalog, schema, and volume if they don't exist ---
    #print(f"Ensuring catalog '{catalog}' exists...")
    #spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")

    print(f"Ensuring schema '{catalog}.{schema_name}' exists...")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema_name}`")

    print(f"Ensuring volume '{catalog}.{schema_name}.NEW_news_external_vol' exists...")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema_name}`.`NEW_news_external_vol`")
    print(f"Volume ready at: {volume_path}")

    # Log exactly what type is arriving so this is never ambiguous again
    print(f"save_data_to_landing_zone received type: {type(data)} | class name: {type(data).__name__} | module: {type(data).__module__}")

    data_type = type(data).__name__

    if data_type == "DataFrame":
        if hasattr(data, "toPandas"):
            print("Detected Spark DataFrame, converting via toPandas()")
            data_as_json = json.dumps(
                json.loads(data.toPandas().to_json(orient="records"))
            )
        else:
            print("Detected Pandas DataFrame")
            data_as_json = json.dumps(
                json.loads(data.to_json(orient="records"))
            )
    elif data_type == "dict":
        print("Detected dict")
        data_as_json = json.dumps(data.get("feed", []))
    elif data_type == "list":
        print("Detected list")
        data_as_json = json.dumps(data)
    else:
        raise TypeError(
            f"Unsupported data type: {type(data).__name__} "
            f"(module: {type(data).__module__}). "
            f"Expected Spark/Pandas DataFrame, dict, or list."
        )

    # --- Write to volume ---
    dbutils.fs.put(file_path, data_as_json, overwrite=True)
    print(f"Saved to: {file_path}")

