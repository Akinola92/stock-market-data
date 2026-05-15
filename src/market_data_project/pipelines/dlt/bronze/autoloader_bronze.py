import dlt

from pyspark.sql.functions import explode, col , to_timestamp , expr , array_join, from_json

# Read catalog from DLT pipeline configuration
catalog = spark.conf.get("catalog", "prices_project_dev")  # fallback for safety

volume_base = f"/Volumes/{catalog}/landing/NEW_news_external_vol"

ticker = "AAPL"

@dlt.table(
    table_properties = {"quality" : "bronze"},
    comment = "News data from Alphavantage api using AUTOLOADER"
)
def news_autoloader_bronze():
    df = (spark.readStream
    .format("cloudFiles")
    #.option("cloudFiles.schemaHints", "title string, authors array<string>, banner_image string, category_within_source string, time_published string, summary string, source string, url string, overall_sentiment_label string, overall_sentiment_score double, sentiment array<struct<ticker: string, relevance_score: string, ticker_sentiment_label: string, ticker_sentiment_score: string>>, topics array<struct<relevance_score: string, topic: string>>")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.schemaLocation", f"{volume_base}/autoloader/schemas/")
    .option("pathGlobFilter","*.json")
    .option("cloudFiles.schemaEvolutionMode","addNewColumns")
    .load(f"{volume_base}/")
    )


    return df