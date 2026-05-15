"""
import dlt

from pyspark.sql.functions import explode, col , to_timestamp , expr, array_join, from_json
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, DoubleType

from pyspark.sql.functions import current_timestamp

rules = {
    "valid_published_date": "time_published IS NOT NULL",
    "valid_sentiment_score": "overall_sentiment_score >= -1"
} 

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

## Apply transformations to the News data (Silver)

@dlt.view(comment = "Transforming bronze News Data")

def transformed_silver():
    # df = spark.read.table("LIVE.news_bronze")
    # df = spark.read.table("LIVE.news_autoloader_bronze")
    df = dlt.read_stream("news_autoloader_bronze")

    ## Defining the schema

    from pyspark.sql.functions import col, explode, from_json
    from pyspark.sql.types import ArrayType, StructType, StructField, StringType, DoubleType



    #df_feed = df.select(explode(from_json(col("feed"), schema)).alias("article"))

    #df_feed = df.select(explode(from_json(col("feed"), schema)))

    ## Exploding the raw JSON file

    # df_feed = df.select(explode("feed").alias("article"))

    df_exploded = df.select(col("title"), col("authors"), col("banner_image"),
    col("category_within_source"), col("time_published"), col("summary"), col("source"),
    col("url"), col("overall_sentiment_label"), col("overall_sentiment_score"), col("ticker_sentiment").alias("sentiment"),
    col("topics").alias("topics"), col("requested_ticker")
    ).select(col("title"), col("authors"), col("banner_image"), col("category_within_source"), col("time_published"), col("summary"),
    col("source"), col("url"), col("overall_sentiment_label"), col("overall_sentiment_score"), col("sentiment"), col("topics"), col("requested_ticker"))

    ### Applying transformations


    df = df_exploded.withColumn("time_published" , to_timestamp(col("time_published"), "yyyyMMdd'T'HHmmss") ) \
        .withColumn("ticker", col("requested_ticker")) 
        #.withColumn("ticker", expr(f"'{ticker}'"))#.withColumn("authors", array_join(col("authors"), ", "))
        #.withColumn("related_companies", expr(f"filter(sentiment, x -> x['ticker'] != '{ticker}')")) \
    
    return df


@dlt.table(
    table_properties = {"quality": "silver"}, 
    comment = "Silver News Table",
    name = "news_silver"
)
@dlt.expect_all_or_drop(rules)
def news_silver():
    df = dlt.read_stream("transformed_silver").withColumn("insert_date", current_timestamp())
    return df
"""

import dlt
from pyspark.sql.functions import col, to_timestamp, current_timestamp, from_json
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, DoubleType

rules = {
    "valid_published_date": "time_published IS NOT NULL",
    "valid_sentiment_score": "overall_sentiment_score >= -1"
}

ticker_sentiment_schema = ArrayType(StructType([
    StructField("relevance_score", StringType(), True),
    StructField("ticker", StringType(), True),
    StructField("ticker_sentiment_label", StringType(), True),
    StructField("ticker_sentiment_score", StringType(), True)
]))

topics_schema = ArrayType(StructType([
    StructField("relevance_score", StringType(), True),
    StructField("topic", StringType(), True)
]))

record_schema = StructType([
    StructField("authors", StringType(), True),           # string — already converted at ingestion
    StructField("banner_image", StringType(), True),
    StructField("category_within_source", StringType(), True),
    StructField("overall_sentiment_label", StringType(), True),
    StructField("overall_sentiment_score", StringType(), True),
    StructField("requested_ticker", StringType(), True),
    StructField("source", StringType(), True),
    StructField("source_domain", StringType(), True),
    StructField("summary", StringType(), True),
    StructField("ticker_sentiment", StringType(), True),  # string — converted at ingestion, parsed below
    StructField("time_published", StringType(), True),
    StructField("title", StringType(), True),
    StructField("topics", StringType(), True),            # string — converted at ingestion, parsed below
    StructField("url", StringType(), True)
])


@dlt.view(comment="Transforming bronze News Data")
def transformed_silver():
    return (
        dlt.read_stream("news_autoloader_bronze")
        .select(
            col("title"),
            col("authors"),
            col("banner_image"),
            col("category_within_source"),
            col("time_published"),
            col("summary"),
            col("source"),
            col("url"),
            col("overall_sentiment_label"),
            col("overall_sentiment_score"),
            # parse stringified arrays back to proper types
            from_json(col("ticker_sentiment"), ticker_sentiment_schema).alias("sentiment"),
            from_json(col("topics"), topics_schema).alias("topics"),
            col("requested_ticker")
        )
        .withColumn("time_published", to_timestamp(col("time_published"), "yyyyMMdd'T'HHmmss"))
        .withColumn("ticker", col("requested_ticker"))
    )


@dlt.table(
    table_properties={"quality": "silver"},
    comment="Silver News Table",
    name="news_silver"
)
@dlt.expect_all_or_drop(rules)
def news_silver():
    return (
        dlt.read_stream("transformed_silver")
        .withColumn("insert_date", current_timestamp())
    )