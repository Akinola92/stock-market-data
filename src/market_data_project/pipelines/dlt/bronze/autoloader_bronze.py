import dlt

from pyspark.sql.functions import explode, col , to_timestamp , expr , array_join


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
    .option("cloudFiles.schemaLocation", f"/Volumes/prices_project/landing/news_external_vol/{ticker}/autoloader/schemas/")
    .option("pathGlobFilter","*.json")
    .option("cloudFiles.schemaEvolutionMode","addNewColumns")
    .load(f"/Volumes/prices_project/landing/news_external_vol/{ticker}/")
    )


    return df