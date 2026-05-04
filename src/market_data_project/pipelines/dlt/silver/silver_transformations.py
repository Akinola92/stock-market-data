import dlt

from pyspark.sql.functions import explode, col , to_timestamp , expr

from pyspark.sql.functions import array_join
#from tests.conftest import spark

ticker = "AAPL"


## Apply transformations to the News data (Silver)

@dlt.view(comment = "Transforming bronze News Data")

def transformed_silver():
    # df = spark.read.table("LIVE.news_bronze")
    # df = spark.read.table("LIVE.news_autoloader_bronze")
    df = dlt.read_stream("news_autoloader_bronze")

    ## Defining the schema

    from pyspark.sql.functions import col, explode, from_json
    from pyspark.sql.types import ArrayType, StructType, StructField, StringType, DoubleType

    schema = ArrayType(StructType([
        StructField("authors", ArrayType(StringType())),
        StructField("banner_image", StringType()),
        StructField("category_within_source", StringType()),
        StructField("overall_sentiment_label", StringType()),
        StructField("overall_sentiment_score", DoubleType()),
        StructField("source", StringType()),
        StructField("source_domain", StringType()),
        StructField("summary", StringType()),
        StructField("ticker_sentiment", ArrayType(StructType([
            StructField("relevance_score", StringType()),
            StructField("ticker", StringType()),
            StructField("ticker_sentiment_label", StringType()),
            StructField("ticker_sentiment_score", StringType())
        ]))),
        StructField("time_published", StringType()),
        StructField("title", StringType()),
        StructField("topics", ArrayType(StructType([
            StructField("relevance_score", StringType()),
            StructField("topic", StringType())
        ]))),
        StructField("url", StringType())
    ]))

    df_feed = df.select(explode(from_json(col("feed"), schema)).alias("article"))

    ## Exploding the raw JSON file

    # df_feed = df.select(explode("feed").alias("article"))

    df_exploded = df_feed.select(col("article.title"), col("article.authors"), col("article.banner_image"),
    col("article.category_within_source"), col("article.time_published"), col("article.summary"), col("article.source"),
    col("article.url"), col("article.overall_sentiment_label"), col("article.overall_sentiment_score"), col("article.ticker_sentiment").alias("sentiment"),
    col("article.topics").alias("topics")
    ).select(col("title"), col("authors"), col("banner_image"), col("category_within_source"), col("time_published"), col("summary"),
    col("source"), col("url"), col("overall_sentiment_label"), col("overall_sentiment_score"), col("sentiment"), col("topics"))

    ### Applying transformations


    df = df_exploded.withColumn("time_published" , to_timestamp(col("time_published"), "yyyyMMdd'T'HHmmss") ) \
        .withColumn("related_companies", expr(f"filter(sentiment, x -> x['ticker'] != '{ticker}')")) \
        .withColumn("ticker", expr(f"'{ticker}'")).withColumn("authors", array_join(col("authors"), ", "))
    
    return df

## Create Materialized view adding the current_date

from pyspark.sql.functions import current_timestamp

rules = {
    "valid_published_date": "time_published IS NOT NULL",
    "valid_sentiment_score": "overall_sentiment_score >= -1"
} 

@dlt.table(
    table_properties = {"quality": "silver"}, 
    comment = "Silver News Table",
    name = "news_silver"
)
@dlt.expect_all_or_drop(rules)
def news_silver():
    #df = spark.read.table("LIVE.transformed_silver").withColumn("insert_date", current_timestamp())
    df = dlt.read_stream("transformed_silver").withColumn("insert_date", current_timestamp())
    return df
