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
            col("overall_sentiment_score").cast(DoubleType()),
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