def fetch_market_data_v2(
    spark,
    ticker=None,
    tickers=None,
    order="asc",
    limit=10,
    sort="ticker",
):
    """
    Fetches market snapshot data for one or more tickers and returns a Spark DataFrame.

    Uses the v2 single-ticker endpoint when one ticker is provided, or the v3 snapshot
    endpoint for multiple tickers. The API key is retrieved from the Azure Key Vault secret scope.

    Args:
        spark: Active SparkSession instance
        ticker: A single ticker string (e.g. "AAPL"). Use either this or tickers, not both.
        tickers: A list of ticker strings or a comma-separated string (e.g. ["AAPL", "MSFT"])
        order: Sort order for multi-ticker results, "asc" or "desc" (default: "asc")
        limit: Maximum number of results for multi-ticker requests (default: 10)
        sort: Field to sort multi-ticker results by (default: "ticker")

    Returns:
        Spark DataFrame containing the flattened market snapshot data

    Raises:
        ValueError: If neither ticker nor tickers is provided, or if the API returns no rows

    Examples:
        fetch_market_data_v2(spark, ticker="AAPL")
        fetch_market_data_v2(spark, tickers=["AAPL", "MSFT"], limit=50, order="desc")
    """
    import requests
    from pandas import json_normalize
    from pyspark.sql import SparkSession
    from pyspark.dbutils import DBUtils

    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)
    massive_api_key = dbutils.secrets.get(scope="az-kv-scope", key="massive-api-key")

    if ticker and not tickers:
        ticker_list = [ticker]
    elif isinstance(tickers, str):
        ticker_list = [t.strip().upper() for t in tickers.split(",") if t.strip()]
    elif tickers:
        ticker_list = [str(t).strip().upper() for t in tickers if str(t).strip()]
    else:
        raise ValueError("Provide either ticker='AAPL' or tickers=['AAPL', 'MSFT', ...].")

    if len(ticker_list) == 1:
        symbol = ticker_list[0]
        print(f"Fetching market data for single ticker: {symbol}...")
        url = f"https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers/{symbol}"
        params = {"apiKey": massive_api_key}
    else:
        print(f"Fetching market data for {len(ticker_list)} tickers via v3 snapshot...")
        url = "https://api.massive.com/v3/snapshot"
        params = {
            "order": order,
            "limit": int(limit),
            "sort": sort,
            "ticker.any_of": ",".join(ticker_list),
            "apiKey": massive_api_key,
        }

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    if isinstance(data.get("results"), list):
        flat = json_normalize(data["results"])
        if "request_id" in data and "request_id" not in flat.columns:
            flat["request_id"] = data["request_id"]
        if "status" in data and "status" not in flat.columns:
            flat["status"] = data["status"]
    else:
        flat = json_normalize(data)

    if flat.empty:
        raise ValueError("Massive API returned no rows for the provided ticker filter.")

    df = spark.createDataFrame(flat.to_dict(orient="records"))
    print("Market data fetched successfully.")
    return df


def add_ingestion_date(df):
    """
    Adds an ingestion timestamp column to the DataFrame.

    Args:
        df: Spark DataFrame to annotate

    Returns:
        Spark DataFrame with an additional ingestion_date column set to the current timestamp
    """
    import pyspark.sql.functions as F

    print("Adding ingestion date to DataFrame...")
    return df.withColumn("ingestion_date", F.current_timestamp())
        
    
def parse_table_name(table_string):
    """
    Splits a fully qualified Unity Catalog table name into its component parts.

    Args:
        table_string: Fully qualified table name in the format "catalog.schema.table"

    Returns:
        Dictionary with keys "catalog", "schema", and "table"

    Examples:
        parse_table_name("prices_project_prod.bronze.multi_stock_market_data")
        -> {"catalog": "prices_project_prod", "schema": "bronze", "table": "multi_stock_market_data"}
    """
    parts = table_string.split('.')
    return {
        "catalog": parts[0],
        "schema":  parts[1],
        "table":   parts[2]
    }

def write_to_bronze_v2(df, target_table, spark, merge_col):
    """
    Writes a Spark DataFrame to a Unity Catalog Delta table in the bronze layer.

    Creates the target schema if it does not exist. On first run the table is created
    via append; on subsequent runs a merge is performed to insert only new rows,
    matched on the provided merge column and ticker. Missing columns are added as null
    to prevent schema mismatch errors.

    Args:
        df: Spark DataFrame to write
        target_table: Fully qualified table name in the format "catalog.schema.table"
        spark: Active SparkSession instance
        merge_col: Column name to use as the primary merge key alongside ticker

    Raises:
        Exception: If the write or merge operation fails
    """
    import pyspark.sql.functions as F
    parsed = parse_table_name(target_table)

    target_schema = f'{parsed["catalog"]}.{parsed["schema"]}'


    # Use a UC table so storage auth is handled by Unity Catalog.
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")

    print("Attempting to write to Data Lake...")

    try:
        if not spark.catalog.tableExists(target_table):
            # Initialize the target table on first run.
            df.write.format("delta").mode("append").saveAsTable(target_table)
        else:
            from delta.tables import DeltaTable

            # Align source schema to target: add any missing columns as null so the
            # merge doesn't fail on schema mismatches (e.g. ticker.day.dv absent in API response).
            target_columns = [f.name for f in spark.table(target_table).schema.fields]
            source_columns = df.columns
            for col in target_columns:
                if col not in source_columns:
                    df = df.withColumn(col, F.lit(None).cast("string"))

            merge_condition = (
                f"target.`{merge_col}` = source.`{merge_col}` "
                f"AND target.`ticker` = source.`ticker`"
            )

            (
                DeltaTable.forName(spark, target_table)
                .alias("target")
                .merge(df.alias("source"), merge_condition)
                .whenNotMatchedInsertAll()
                .execute()
            )
        print("Data successfully written to Data Lake.")
    except Exception as e:
        raise Exception(f"Failed to write data to {target_table}: {e}") from e
        